package com.danven.reporting;

import com.danven.reporting.OccurrenceReports.OccurrenceTotals;
import com.danven.reporting.OccurrenceReports.UnattributedPayments;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

/**
 * Read-time aggregation over the two current-state projections. Checkout counts and payment amounts are aggregated
 * separately per occurrence and only then combined, so several payment attempts for one checkout never multiply its
 * booking counts. Callers own the (read-only) transaction.
 */
@Repository
class OccurrenceReportRepository {
    private static final String TOTALS =
            """
            WITH c AS (
              SELECT occurrence_id,
                count(*) FILTER (WHERE resolution='CONFIRMED') AS confirmed,
                coalesce(sum(seat_count) FILTER (WHERE resolution='CONFIRMED'),0) AS confirmed_seats,
                count(*) FILTER (WHERE resolution='CANCELLED') AS cancelled,
                count(*) FILTER (WHERE resolution='REFUND_REQUIRED') AS refund_required,
                count(*) FILTER (WHERE resolution='OPEN') AS open,
                count(*) FILTER (WHERE resolution='EXPIRED') AS expired
              FROM reporting.checkout_projection %s GROUP BY occurrence_id
            ), m AS (
              SELECT k.occurrence_id, sum(p.captured_minor) AS captured, sum(p.refunded_minor) AS refunded
              FROM reporting.payment_projection p JOIN reporting.checkout_projection k ON k.checkout_id=p.checkout_id
              GROUP BY k.occurrence_id
            )
            SELECT c.occurrence_id,c.confirmed,c.confirmed_seats,c.cancelled,c.refund_required,c.open,c.expired,
              coalesce(m.captured,0) AS captured,coalesce(m.refunded,0) AS refunded
            FROM c LEFT JOIN m ON m.occurrence_id=c.occurrence_id ORDER BY c.occurrence_id
            """;
    private static final RowMapper<OccurrenceTotals> ROW =
            (r, n) ->
                    new OccurrenceTotals(
                            r.getObject("occurrence_id", UUID.class),
                            r.getLong("confirmed"),
                            r.getLong("confirmed_seats"),
                            r.getLong("cancelled"),
                            r.getLong("refund_required"),
                            r.getLong("open"),
                            r.getLong("expired"),
                            r.getLong("captured"),
                            r.getLong("refunded"),
                            r.getLong("captured") - r.getLong("refunded"),
                            "SGD");
    private final JdbcTemplate db;

    OccurrenceReportRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * @return totals for every occurrence named by a projected checkout
     */
    List<OccurrenceTotals> occurrences() {
        return db.query(TOTALS.formatted(""), ROW);
    }

    /**
     * @param occurrence occurrence ID
     * @return its totals, or empty when no projected checkout names it
     */
    List<OccurrenceTotals> occurrence(UUID occurrence) {
        return db.query(TOTALS.formatted("WHERE occurrence_id=?"), ROW, occurrence);
    }

    /**
     * @return payments whose checkout has not been projected yet
     */
    UnattributedPayments unattributed() {
        return db.queryForObject(
                """
                SELECT count(*),coalesce(sum(captured_minor),0),coalesce(sum(refunded_minor),0)
                FROM reporting.payment_projection p
                WHERE NOT EXISTS(SELECT 1 FROM reporting.checkout_projection k WHERE k.checkout_id=p.checkout_id)
                """,
                (r, n) -> new UnattributedPayments(r.getLong(1), r.getLong(2), r.getLong(3), r.getLong(2) - r.getLong(3), "SGD"));
    }

    /**
     * @return retained and unresolved quarantined records of every source
     */
    OccurrenceReports.Diagnostics diagnostics() {
        return db.queryForObject(
                "SELECT count(*),count(*) FILTER (WHERE resolved_at IS NULL) FROM messaging.quarantine",
                (r, n) -> new OccurrenceReports.Diagnostics(r.getLong(1), r.getLong(2)));
    }
}
