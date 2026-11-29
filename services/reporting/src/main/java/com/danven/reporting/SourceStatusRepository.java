package com.danven.reporting;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

/**
 * {@code reporting.source_status} SQL: per-source processing stamps and counters, lag samples and the rebuild flag.
 * Callers own transactions.
 */
@Repository
class SourceStatusRepository {
    private final JdbcTemplate db;

    SourceStatusRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * Stored status of one source, read with the database time it was read at.
     *
     * @param source {@code booking} or {@code payment}
     * @param topic source topic
     * @param lastAppliedAt last projection change, or null
     * @param lastProcessedAt last valid fact classified, or null
     * @param lagRecords last complete lag sample, or null
     * @param lagSampledAt time of that sample, or null
     * @param caughtUpAt last sample time the lag was zero, or null
     * @param rebuildStartedAt set from a rebuild (or a fresh database) until both sources catch up
     * @param now database time of the read
     */
    record SourceStatus(
            String source,
            String topic,
            Instant lastAppliedAt,
            Instant lastProcessedAt,
            Long lagRecords,
            Instant lagSampledAt,
            Instant caughtUpAt,
            Instant rebuildStartedAt,
            Instant now) {}

    /**
     * Records one valid, durably classified fact in the caller's transaction. {@code last_applied_at} moves only when
     * a projection row changed; {@code last_processed_at} moves for every applied, duplicate or stale fact.
     *
     * @param source {@code booking} or {@code payment}
     * @param outcome classification of the fact
     * @param factOccurredAt producer time of an applied fact
     */
    void recordProcessed(String source, ProjectionOutcome outcome, Instant factOccurredAt) {
        boolean applied = outcome == ProjectionOutcome.APPLIED;
        int updated =
                db.update(
                        """
                        UPDATE reporting.source_status SET last_processed_at=clock_timestamp(),
                          last_applied_at=CASE WHEN ? THEN clock_timestamp() ELSE last_applied_at END,
                          last_fact_occurred_at=CASE WHEN ? THEN GREATEST(last_fact_occurred_at,?) ELSE last_fact_occurred_at END,
                          applied_count=applied_count+?,duplicate_count=duplicate_count+?,stale_count=stale_count+?
                        WHERE source=?
                        """,
                        applied,
                        applied,
                        Timestamp.from(factOccurredAt),
                        applied ? 1 : 0,
                        outcome == ProjectionOutcome.DUPLICATE ? 1 : 0,
                        outcome == ProjectionOutcome.STALE ? 1 : 0,
                        source);
        if (updated != 1) {
            throw new IllegalStateException("Missing source status row for " + source);
        }
    }

    /**
     * @return both sources, ordered by name, each with the read's database time
     */
    List<SourceStatus> sources() {
        return db.query(
                """
                SELECT source,topic,last_applied_at,last_processed_at,lag_records,lag_sampled_at,caught_up_at,
                  rebuild_started_at,clock_timestamp() FROM reporting.source_status ORDER BY source
                """,
                (r, n) ->
                        new SourceStatus(
                                r.getString(1),
                                r.getString(2),
                                instant(r.getTimestamp(3)),
                                instant(r.getTimestamp(4)),
                                r.getObject(5) == null ? null : r.getLong(5),
                                instant(r.getTimestamp(6)),
                                instant(r.getTimestamp(7)),
                                instant(r.getTimestamp(8)),
                                instant(r.getTimestamp(9))));
    }

    /**
     * Stores one complete lag sample. A zero lag also stamps {@code caught_up_at}, unless the projector has no
     * partition assignment (a stopped or not-yet-started consumer is never treated as caught up).
     *
     * @param source {@code booking} or {@code payment}
     * @param lagRecords published records not yet committed by Reporting's group
     * @param assigned true when the local projector currently owns partitions
     */
    void recordLag(String source, long lagRecords, boolean assigned) {
        db.update(
                """
                UPDATE reporting.source_status SET lag_records=?,lag_sampled_at=clock_timestamp(),
                  caught_up_at=CASE WHEN ? THEN clock_timestamp() ELSE caught_up_at END
                WHERE source=?
                """,
                lagRecords,
                lagRecords == 0 && assigned,
                source);
    }

    /**
     * Ends REBUILDING once every source has been caught up since the rebuild started.
     *
     * @return number of source rows cleared
     */
    int finishRebuildIfCaughtUp() {
        return db.update(
                """
                UPDATE reporting.source_status SET rebuild_started_at=NULL
                WHERE rebuild_started_at IS NOT NULL AND NOT EXISTS(
                  SELECT 1 FROM reporting.source_status s WHERE s.rebuild_started_at IS NOT NULL
                    AND (s.caught_up_at IS NULL OR s.caught_up_at<s.rebuild_started_at))
                """);
    }

    private static Instant instant(Timestamp timestamp) {
        return timestamp == null ? null : timestamp.toInstant();
    }
}
