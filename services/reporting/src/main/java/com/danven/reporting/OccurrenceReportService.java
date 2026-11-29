package com.danven.reporting;

import com.danven.reporting.OccurrenceReports.*;
import com.danven.reporting.SourceStatusRepository.SourceStatus;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Assembles occurrence reports and their freshness. Totals, unattributed payments, quarantine count and source status
 * come from one read-only repeatable-read snapshot, so a report is never internally mixed.
 */
@Service
public class OccurrenceReportService {
    private final OccurrenceReportRepository reports;
    private final SourceStatusRepository status;
    private final TransactionTemplate tx;
    private final Duration staleAfter;

    OccurrenceReportService(
            OccurrenceReportRepository reports,
            SourceStatusRepository status,
            TransactionTemplate tx,
            @Value("${reporting.stale-after:PT30S}") Duration staleAfter) {
        this.reports = reports;
        this.status = status;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setReadOnly(true);
        this.tx.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);
        this.tx.setTimeout(10);
        this.staleAfter = staleAfter;
    }

    /**
     * @return every projected occurrence, unattributed payments, freshness and diagnostics
     */
    public ReportList list() {
        return tx.execute(
                s -> {
                    var sources = status.sources();
                    return new ReportList(
                            sources.getFirst().now(),
                            freshness(sources, staleAfter),
                            new Diagnostics(reports.quarantined()),
                            reports.occurrences(),
                            reports.unattributed());
                });
    }

    /**
     * @param occurrence occurrence ID
     * @return its report; {@code occurrence()} is null when no projected checkout names it (which may only mean the
     *     projection has not caught up, so freshness is always returned)
     */
    public OccurrenceReport occurrence(UUID occurrence) {
        return tx.execute(
                s -> {
                    var sources = status.sources();
                    var totals = reports.occurrence(occurrence);
                    return new OccurrenceReport(
                            sources.getFirst().now(),
                            freshness(sources, staleAfter),
                            new Diagnostics(reports.quarantined()),
                            totals.isEmpty() ? null : totals.getFirst());
                });
    }

    /**
     * @param sources both source rows
     * @param staleAfter how long Reporting may be behind, or unsampled, before it is STALE
     * @return overall status (REBUILDING over STALE over FRESH) and per-source detail
     */
    static Freshness freshness(List<SourceStatus> sources, Duration staleAfter) {
        SourceFreshness booking = null, payment = null;
        for (var source : sources) {
            var detail = source(source, staleAfter);
            if (source.source().equals("booking")) {
                booking = detail;
            } else {
                payment = detail;
            }
        }
        if (booking == null || payment == null) {
            throw new IllegalStateException("Both source status rows are required");
        }
        String overall =
                rank(booking.status()) >= rank(payment.status()) ? booking.status() : payment.status();
        return new Freshness(overall, booking, payment);
    }

    /**
     * @param s stored source status with its read time
     * @param staleAfter freshness threshold
     * @return REBUILDING while a rebuild (or fresh-database bootstrap) runs; STALE without a recent complete sample,
     *     without a confirmed catch-up, or when behind for longer than the threshold; otherwise FRESH
     */
    static SourceFreshness source(SourceStatus s, Duration staleAfter) {
        Long lagSeconds = null;
        if (s.lagRecords() != null) {
            Instant behindSince = firstNonNull(s.caughtUpAt(), s.rebuildStartedAt(), s.lagSampledAt());
            lagSeconds = s.lagRecords() == 0 ? 0L : Math.max(0, Duration.between(behindSince, s.now()).toSeconds());
        }
        String state;
        if (s.rebuildStartedAt() != null) {
            state = "REBUILDING";
        } else if (s.lagSampledAt() == null
                || Duration.between(s.lagSampledAt(), s.now()).compareTo(staleAfter) > 0
                || s.caughtUpAt() == null
                || lagSeconds > staleAfter.toSeconds()) {
            state = "STALE";
        } else {
            state = "FRESH";
        }
        return new SourceFreshness(
                state,
                s.lastAppliedAt(),
                s.lastProcessedAt(),
                s.lagRecords(),
                s.lagSampledAt(),
                s.caughtUpAt(),
                lagSeconds);
    }

    private static int rank(String state) {
        return switch (state) {
            case "REBUILDING" -> 2;
            case "STALE" -> 1;
            default -> 0;
        };
    }

    private static Instant firstNonNull(Instant... values) {
        for (var value : values) {
            if (value != null) {
                return value;
            }
        }
        throw new IllegalStateException("A complete lag sample always has a sample time");
    }
}
