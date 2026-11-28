package com.danven.reporting;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;

/** {@code reporting.source_status} SQL: per-source processing stamps and counters. Callers own transactions. */
@Repository
class SourceStatusRepository {
    private final JdbcTemplate db;

    SourceStatusRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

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
}
