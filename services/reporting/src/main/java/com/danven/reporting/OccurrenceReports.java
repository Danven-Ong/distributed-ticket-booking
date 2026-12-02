package com.danven.reporting;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Response records of the occurrence report API ({@code docs/api.md}); amounts are SGD minor units. */
public final class OccurrenceReports {
    private OccurrenceReports() {}

    /**
     * Totals for one occurrence. Booking counts come only from checkout facts; cash comes only from payment facts.
     *
     * @param occurrenceId event occurrence
     * @param confirmedBookings checkouts currently CONFIRMED
     * @param confirmedSeats seats of those confirmed checkouts
     * @param cancelledBookings checkouts CANCELLED after confirmation
     * @param refundRequiredCheckouts checkouts paid but not booked, owed a refund
     * @param openCheckouts checkouts still in progress
     * @param expiredCheckouts checkouts that ended unpaid
     * @param capturedMinor captured across every payment attempt of these checkouts
     * @param refundedMinor refunded across those attempts
     * @param netCashFlowMinor captured minus refunded; cash flow, not recognized revenue
     * @param currency always SGD
     */
    public record OccurrenceTotals(
            UUID occurrenceId,
            long confirmedBookings,
            long confirmedSeats,
            long cancelledBookings,
            long refundRequiredCheckouts,
            long openCheckouts,
            long expiredCheckouts,
            long capturedMinor,
            long refundedMinor,
            long netCashFlowMinor,
            String currency) {}

    /**
     * Payment facts whose checkout fact has not been projected; they move to an occurrence once it arrives.
     *
     * @param payments payment attempts
     * @param capturedMinor captured by those attempts
     * @param refundedMinor refunded by those attempts
     * @param netCashFlowMinor captured minus refunded
     * @param currency always SGD
     */
    public record UnattributedPayments(
            long payments, long capturedMinor, long refundedMinor, long netCashFlowMinor, String currency) {}

    /**
     * Transport freshness of one source topic: whether Reporting has consumed what was already published. Facts still
     * in a producer's outbox are invisible here.
     *
     * @param status FRESH, STALE or REBUILDING
     * @param lastAppliedAt last projection change from this source, or null
     * @param lastProcessedAt last valid fact applied, ignored as duplicate or ignored as stale, or null
     * @param lagRecords published records not yet committed by Reporting's group, or null before a complete sample
     * @param lagSampledAt time of the last complete lag sample, or null
     * @param caughtUpAt last sample time the lag was zero, or null
     * @param lagSeconds seconds Reporting has been behind (0 when caught up), or null before a complete sample
     */
    public record SourceFreshness(
            String status,
            Instant lastAppliedAt,
            Instant lastProcessedAt,
            Long lagRecords,
            Instant lagSampledAt,
            Instant caughtUpAt,
            Long lagSeconds) {}

    /**
     * @param status REBUILDING if any source is rebuilding, else STALE if any is stale, else FRESH
     * @param booking {@code booking.facts.v1}
     * @param payment {@code payment.facts.v1}
     */
    public record Freshness(String status, SourceFreshness booking, SourceFreshness payment) {}

    /**
     * @param quarantinedCount retained quarantined records, resolved or not
     * @param unresolvedQuarantinedCount quarantined records no operator has resolved; a FRESH projection can still be
     *     missing these facts
     */
    public record Diagnostics(long quarantinedCount, long unresolvedQuarantinedCount) {}

    /**
     * @param generatedAt Reporting database time of the read
     * @param freshness per-source freshness
     * @param diagnostics quarantine visibility
     * @param occurrences every occurrence named by a projected checkout, ordered by ID
     * @param unattributed payments not yet attributed to an occurrence
     */
    public record ReportList(
            Instant generatedAt,
            Freshness freshness,
            Diagnostics diagnostics,
            List<OccurrenceTotals> occurrences,
            UnattributedPayments unattributed) {}

    /**
     * @param generatedAt Reporting database time of the read
     * @param freshness per-source freshness
     * @param diagnostics quarantine visibility
     * @param occurrence totals for the requested occurrence
     */
    public record OccurrenceReport(
            Instant generatedAt, Freshness freshness, Diagnostics diagnostics, OccurrenceTotals occurrence) {}
}
