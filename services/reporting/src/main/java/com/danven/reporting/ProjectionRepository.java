package com.danven.reporting;

import com.danven.reporting.messaging.ReportingFactContracts.CheckoutFactMessage;
import com.danven.reporting.messaging.ReportingFactContracts.PaymentFactMessage;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;

/**
 * Projection SQL over Reporting's own schema. Callers own transactions. Every upsert is version-fenced: it changes a row
 * only for a higher version whose immutable fields match the stored row.
 */
@Repository
class ProjectionRepository {
    private final JdbcTemplate db;

    ProjectionRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * Stored version and content fingerprint, plus whether the incoming fact's immutable fields match.
     *
     * @param version stored fact version
     * @param bodyHash stored exact-byte fingerprint
     * @param immutableMatches true when the incoming fact keeps every immutable field
     */
    record Stored(long version, String bodyHash, boolean immutableMatches) {}

    /**
     * @param m validated checkout fact
     * @param hash exact-byte fingerprint
     * @return true if inserted or advanced to this version
     */
    boolean upsertCheckout(CheckoutFactMessage m, String hash) {
        var f = m.payload();
        return !db.queryForList(
                        """
                        INSERT INTO reporting.checkout_projection(checkout_id,occurrence_id,seat_count,amount_minor,currency,
                          resolution,booking_id,confirmed_at,cancelled_at,created_at,version,body_hash,fact_occurred_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(checkout_id) DO UPDATE SET resolution=EXCLUDED.resolution,booking_id=EXCLUDED.booking_id,
                          confirmed_at=EXCLUDED.confirmed_at,cancelled_at=EXCLUDED.cancelled_at,version=EXCLUDED.version,
                          body_hash=EXCLUDED.body_hash,fact_occurred_at=EXCLUDED.fact_occurred_at,applied_at=clock_timestamp()
                        WHERE checkout_projection.version<EXCLUDED.version
                          AND checkout_projection.occurrence_id=EXCLUDED.occurrence_id
                          AND checkout_projection.seat_count=EXCLUDED.seat_count
                          AND checkout_projection.amount_minor=EXCLUDED.amount_minor
                          AND checkout_projection.created_at=EXCLUDED.created_at
                        RETURNING version
                        """,
                        Long.class,
                        f.checkoutId(),
                        f.occurrenceId(),
                        f.seatCount(),
                        f.amountMinor(),
                        f.currency(),
                        f.resolution(),
                        f.bookingId(),
                        ts(f.confirmedAt()),
                        ts(f.cancelledAt()),
                        ts(f.createdAt()),
                        m.sequence(),
                        hash,
                        ts(m.occurredAt()))
                .isEmpty();
    }

    /**
     * @param m checkout fact the fenced upsert did not store
     * @return the stored row, locked until the caller's transaction ends
     */
    Stored lockCheckout(CheckoutFactMessage m) {
        var f = m.payload();
        return db.queryForObject(
                """
                SELECT version,body_hash,
                  (occurrence_id=? AND seat_count=? AND amount_minor=? AND created_at=?) AS immutable_matches
                FROM reporting.checkout_projection WHERE checkout_id=? FOR UPDATE
                """,
                (r, n) -> new Stored(r.getLong(1), r.getString(2), r.getBoolean(3)),
                f.occurrenceId(),
                f.seatCount(),
                f.amountMinor(),
                ts(f.createdAt()),
                f.checkoutId());
    }

    /**
     * @param m validated payment fact
     * @param hash exact-byte fingerprint
     * @return true if inserted or advanced to this version
     */
    boolean upsertPayment(PaymentFactMessage m, String hash) {
        var f = m.payload();
        return !db.queryForList(
                        """
                        INSERT INTO reporting.payment_projection(payment_id,checkout_id,previous_payment_id,amount_minor,currency,
                          status,payment_version,captured_minor,refunded_minor,refund_id,version,body_hash,fact_occurred_at)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
                        ON CONFLICT(payment_id) DO UPDATE SET previous_payment_id=EXCLUDED.previous_payment_id,
                          status=EXCLUDED.status,payment_version=EXCLUDED.payment_version,
                          captured_minor=EXCLUDED.captured_minor,refunded_minor=EXCLUDED.refunded_minor,
                          refund_id=EXCLUDED.refund_id,version=EXCLUDED.version,body_hash=EXCLUDED.body_hash,
                          fact_occurred_at=EXCLUDED.fact_occurred_at,applied_at=clock_timestamp()
                        WHERE payment_projection.version<EXCLUDED.version
                          AND payment_projection.checkout_id=EXCLUDED.checkout_id
                          AND payment_projection.amount_minor=EXCLUDED.amount_minor
                        RETURNING version
                        """,
                        Long.class,
                        f.paymentId(),
                        f.checkoutId(),
                        f.previousPaymentId(),
                        f.amountMinor(),
                        f.currency(),
                        f.status(),
                        f.paymentVersion(),
                        f.capturedMinor(),
                        f.refundedMinor(),
                        f.refundId(),
                        m.sequence(),
                        hash,
                        ts(m.occurredAt()))
                .isEmpty();
    }

    /**
     * @param m payment fact the fenced upsert did not store
     * @return the stored row, locked until the caller's transaction ends
     */
    Stored lockPayment(PaymentFactMessage m) {
        var f = m.payload();
        return db.queryForObject(
                """
                SELECT version,body_hash,(checkout_id=? AND amount_minor=?) AS immutable_matches
                FROM reporting.payment_projection WHERE payment_id=? FOR UPDATE
                """,
                (r, n) -> new Stored(r.getLong(1), r.getString(2), r.getBoolean(3)),
                f.checkoutId(),
                f.amountMinor(),
                f.paymentId());
    }

    private static Timestamp ts(Instant instant) {
        return instant == null ? null : Timestamp.from(instant);
    }
}
