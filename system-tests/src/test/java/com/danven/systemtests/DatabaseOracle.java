package com.danven.systemtests;

import com.danven.systemtests.ServiceProcess.Kind;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Read-only checks against the services' own databases, from the test only. "No duplicates" (brief section 7): at
 * most one allocation per seat, one captured attempt and one provider charge per checkout, one refund per
 * cancellation, one receipt per applied message.
 */
final class DatabaseOracle {
    private final ServiceStack stack;

    DatabaseOracle(ServiceStack stack) {
        this.stack = stack;
    }

    /** @return every duplicate effect found; empty when the invariants hold */
    List<String> duplicates() {
        var found = new ArrayList<String>();
        stack.db(Kind.INVENTORY)
                .queryForList(
                        "SELECT occurrence_id||'/'||seat_id AS seat, count(*) AS n FROM inventory.purchase_seat"
                                + " GROUP BY 1 HAVING count(*)>1")
                .forEach(row -> found.add("seat sold more than once: " + row));
        var attempts = new HashMap<UUID, UUID>();
        stack.db(Kind.PAYMENT)
                .query(
                        "SELECT id, checkout_id FROM payment.attempt",
                        row -> {
                            attempts.put(row.getObject(1, UUID.class), row.getObject(2, UUID.class));
                        });
        stack.db(Kind.PAYMENT)
                .queryForList(
                        "SELECT checkout_id, count(*) AS n FROM payment.attempt WHERE status IN"
                                + " ('SUCCEEDED','REFUND_PENDING','REFUNDED') GROUP BY 1 HAVING count(*)>1")
                .forEach(row -> found.add("more than one captured attempt: " + row));
        stack.db(Kind.PAYMENT)
                .queryForList(
                        "SELECT a.checkout_id, count(*) AS n FROM payment.refund r JOIN payment.attempt a ON"
                                + " a.id=r.payment_id GROUP BY 1 HAVING count(*)>1")
                .forEach(row -> found.add("more than one refund: " + row));
        var charges = new HashMap<UUID, Integer>();
        for (var row :
                stack.db(Kind.SIMULATOR)
                        .queryForList(
                                "SELECT id FROM simulator.payment WHERE status IN ('SUCCEEDED','REFUNDED')", UUID.class)) {
            UUID checkout = attempts.get(row);
            if (checkout == null) {
                found.add("provider charge with no payment attempt: " + row);
            } else {
                charges.merge(checkout, 1, Integer::sum);
            }
        }
        charges.forEach(
                (checkout, n) -> {
                    if (n > 1) {
                        found.add("more than one provider charge for checkout " + checkout + ": " + n);
                    }
                });
        return found;
    }

    /** Unpublished outbox rows: how many and the oldest age in seconds. */
    record Backlog(long size, double oldestSeconds) {}

    Backlog backlog(Kind kind) {
        return stack.db(kind)
                .queryForObject(
                        "SELECT count(*), COALESCE(extract(epoch FROM clock_timestamp()-min(created_at)),0) FROM"
                                + " messaging.outbox WHERE published_at IS NULL",
                        (row, n) -> new Backlog(row.getLong(1), row.getDouble(2)));
    }

    /** @return rows published per producing service so far (for publication rates) */
    long published(Kind kind) {
        return stack.db(kind)
                .queryForObject("SELECT count(*) FROM messaging.outbox WHERE published_at IS NOT NULL", Long.class);
    }

    long receipts(Kind kind, UUID message) {
        return stack.db(kind)
                .queryForObject("SELECT count(*) FROM messaging.receipt WHERE message_id=?", Long.class, message);
    }

    long parked(Kind kind, String state) {
        return stack.db(kind)
                .queryForObject("SELECT count(*) FROM messaging.parked_message WHERE state=?", Long.class, state);
    }

    long quarantined(Kind kind) {
        return stack.db(kind)
                .queryForObject("SELECT count(*) FROM messaging.quarantine WHERE resolved_at IS NULL", Long.class);
    }

    /** @return outgoing messages of one aggregate on one topic, oldest first: id, sequence, published */
    List<Map<String, Object>> outbox(Kind kind, String topic, UUID aggregate) {
        return stack.db(kind)
                .queryForList(
                        "SELECT id, sequence, published_at IS NOT NULL AS published FROM messaging.outbox WHERE topic=?"
                                + " AND aggregate_id=? ORDER BY sequence",
                        topic,
                        aggregate);
    }

    /**
     * Authoritative totals for one occurrence, in Reporting's terms: confirmed and cancelled bookings and seats from
     * Booking; captured and refunded amounts from Payment for this occurrence's checkouts.
     */
    record Totals(long confirmedBookings, long confirmedSeats, long cancelledBookings, long capturedMinor, long refundedMinor) {}

    Totals totals(UUID occurrence) {
        var booking = stack.db(Kind.BOOKING);
        long confirmed =
                booking.queryForObject(
                        "SELECT count(*) FROM booking.confirmed_booking b WHERE b.occurrence_id=? AND NOT EXISTS"
                                + " (SELECT 1 FROM booking.cancellation c WHERE c.booking_id=b.id)",
                        Long.class,
                        occurrence);
        long seats =
                booking.queryForObject(
                        "SELECT count(*) FROM booking.booked_seat s JOIN booking.confirmed_booking b ON b.id=s.booking_id"
                                + " WHERE b.occurrence_id=? AND NOT EXISTS (SELECT 1 FROM booking.cancellation c WHERE"
                                + " c.booking_id=b.id)",
                        Long.class,
                        occurrence);
        long cancelled =
                booking.queryForObject(
                        "SELECT count(*) FROM booking.cancellation c JOIN booking.confirmed_booking b ON b.id=c.booking_id"
                                + " WHERE b.occurrence_id=?",
                        Long.class,
                        occurrence);
        List<UUID> checkouts =
                booking.queryForList(
                        "SELECT c.id FROM booking.checkout c JOIN booking.hold h ON h.id=c.hold_id WHERE"
                                + " h.occurrence_id=?",
                        UUID.class,
                        occurrence);
        long captured = 0, refunded = 0;
        if (!checkouts.isEmpty()) {
            var ids = checkouts.toArray(new UUID[0]);
            var payment = stack.db(Kind.PAYMENT);
            captured =
                    payment.queryForObject(
                            "SELECT COALESCE(sum(c.amount_minor),0) FROM payment.attempt a JOIN payment.checkout c ON"
                                    + " c.client_id=a.client_id AND c.checkout_id=a.checkout_id WHERE a.status IN ('SUCCEEDED','REFUND_PENDING','REFUNDED')"
                                    + " AND a.checkout_id = ANY(?)",
                            Long.class,
                            (Object) ids);
            refunded =
                    payment.queryForObject(
                            "SELECT COALESCE(sum(c.amount_minor),0) FROM payment.attempt a JOIN payment.checkout c ON"
                                    + " c.client_id=a.client_id AND c.checkout_id=a.checkout_id WHERE a.status='REFUNDED' AND a.checkout_id = ANY(?)",
                            Long.class,
                            (Object) ids);
        }
        return new Totals(confirmed, seats, cancelled, captured, refunded);
    }
}
