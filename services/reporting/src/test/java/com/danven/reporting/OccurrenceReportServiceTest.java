package com.danven.reporting;

import static org.assertj.core.api.Assertions.*;

import com.danven.reporting.SourceStatusRepository.SourceStatus;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/** Freshness thresholds: REBUILDING over STALE over FRESH, and no complete sample is never reported as fresh. */
class OccurrenceReportServiceTest {
    static final Instant NOW = Instant.parse("2026-11-29T12:00:00Z");
    static final Duration STALE_AFTER = Duration.ofSeconds(30);

    static SourceStatus status(String source, Long lag, Instant sampled, Instant caughtUp, Instant rebuild) {
        return new SourceStatus(source, source + ".facts.v1", null, null, lag, sampled, caughtUp, rebuild, NOW);
    }

    static String state(Long lag, Instant sampled, Instant caughtUp, Instant rebuild) {
        return OccurrenceReportService.source(status("booking", lag, sampled, caughtUp, rebuild), STALE_AFTER).status();
    }

    @Test
    void caughtUpWithARecentSampleIsFresh() {
        assertThat(state(0L, NOW.minusSeconds(4), NOW.minusSeconds(4), null)).isEqualTo("FRESH");
        // Briefly behind after a recent catch-up is still fresh.
        assertThat(state(12L, NOW.minusSeconds(2), NOW.minusSeconds(20), null)).isEqualTo("FRESH");
    }

    @Test
    void missingExpiredOrNeverCaughtUpSamplesAreStale() {
        var missing = OccurrenceReportService.source(status("booking", null, null, null, null), STALE_AFTER);
        assertThat(missing.status()).isEqualTo("STALE");
        assertThat(missing.lagRecords()).isNull();
        assertThat(missing.lagSeconds()).isNull();
        assertThat(state(0L, NOW.minusSeconds(31), NOW.minusSeconds(31), null)).isEqualTo("STALE");
        assertThat(state(0L, NOW.minusSeconds(1), null, null)).isEqualTo("STALE");
    }

    @Test
    void behindForLongerThanTheThresholdIsStaleWithItsBehindDuration() {
        var behind = OccurrenceReportService.source(
                status("booking", 7L, NOW.minusSeconds(1), NOW.minusSeconds(45), null), STALE_AFTER);
        assertThat(behind.status()).isEqualTo("STALE");
        assertThat(behind.lagSeconds()).isEqualTo(45);
    }

    @Test
    void rebuildWinsAndMeasuresBehindFromItsStart() {
        var rebuilding = OccurrenceReportService.source(
                status("booking", 300L, NOW.minusSeconds(1), null, NOW.minusSeconds(12)), STALE_AFTER);
        assertThat(rebuilding.status()).isEqualTo("REBUILDING");
        assertThat(rebuilding.lagSeconds()).isEqualTo(12);
        assertThat(state(null, null, null, NOW)).isEqualTo("REBUILDING");
    }

    @Test
    void overallStatusIsTheWorstSource() {
        var fresh = status("booking", 0L, NOW, NOW, null);
        var stale = status("payment", null, null, null, null);
        var rebuilding = status("payment", null, null, null, NOW);
        assertThat(OccurrenceReportService.freshness(List.of(fresh, status("payment", 0L, NOW, NOW, null)), STALE_AFTER).status())
                .isEqualTo("FRESH");
        assertThat(OccurrenceReportService.freshness(List.of(fresh, stale), STALE_AFTER).status()).isEqualTo("STALE");
        assertThat(OccurrenceReportService.freshness(List.of(status("booking", null, null, null, null), rebuilding), STALE_AFTER)
                        .status())
                .isEqualTo("REBUILDING");
    }
}
