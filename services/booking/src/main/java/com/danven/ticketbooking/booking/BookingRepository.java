package com.danven.ticketbooking.booking;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

/** Booking-owned reads; ownership is always filtered in SQL through the saved checkout. */
@Repository
class BookingRepository {
    private static final String HEADERS =
            """
            SELECT b.id, b.checkout_id, b.hold_id, b.confirmed_at,
                   c.amount_minor, c.currency, e.id AS event_id, e.title, e.venue, e.starts_at,
                   x.id AS cancellation_id, x.cancelled_at, r.observed_status, r.observed_at,
                   r.action_required, r.payment_attention, io.id AS inventory_operation_id,io.outcome AS inventory_outcome,io.reason AS inventory_reason
            FROM booking.confirmed_booking b
            JOIN booking.checkout c ON c.id = b.checkout_id
            JOIN catalog.event_occurrence e ON e.id = b.occurrence_id
            LEFT JOIN booking.cancellation x ON x.booking_id=b.id
 LEFT JOIN booking.inventory_operation io ON io.booking_id=b.id AND io.kind='CancelAllocation'
            LEFT JOIN booking.payment_request r ON r.id=c.current_request_id
            WHERE c.owner_id = :owner
            """;

    private final JdbcClient jdbc;

    BookingRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    Optional<Header> find(UUID owner, UUID id) {
        return jdbc.sql(HEADERS + " AND b.id = :id")
                .param("owner", owner)
                .param("id", id)
                .query((r, n) -> header(r))
                .optional();
    }

    List<Header> page(UUID owner, int size, Instant beforeTime, UUID beforeId) {
        String boundary = beforeTime == null ? "" : " AND (b.confirmed_at, b.id) < (:time, :id)";
        var query =
                jdbc.sql(HEADERS + boundary + " ORDER BY b.confirmed_at DESC, b.id DESC LIMIT :size")
                        .param("owner", owner)
                        .param("size", size);
        if (beforeTime != null) {
            query = query.param("time", beforeTime.atOffset(ZoneOffset.UTC)).param("id", beforeId);
        }
        return query.query((r, n) -> header(r)).list();
    }

    List<BookingResponse.Seat> seats(UUID owner, UUID booking) {
        return jdbc.sql(
                        """
                        SELECT s.seat_id, catalog_seat.label, price.price_minor
                        FROM booking.booked_seat s
                        JOIN booking.confirmed_booking b ON b.id = s.booking_id
                        JOIN booking.checkout c ON c.id = b.checkout_id
                        JOIN booking.checkout_seat price ON price.checkout_id = c.id AND price.seat_id = s.seat_id
                        JOIN catalog.seat catalog_seat
                          ON catalog_seat.occurrence_id = s.occurrence_id AND catalog_seat.id = s.seat_id
                        WHERE c.owner_id = :owner AND b.id = :booking
                        ORDER BY catalog_seat.label, s.seat_id
                        """)
                .param("owner", owner)
                .param("booking", booking)
                .query((r, n) -> new BookingResponse.Seat(r.getObject(1, UUID.class), r.getString(2), r.getLong(3)))
                .list();
    }

    /** Count only the already selected page's seats, avoiding seat joins before pagination. */
    Map<UUID, Integer> seatCounts(UUID owner, List<UUID> ids) {
        return jdbc
                .sql(
                        """
                        SELECT b.id, count(*) AS seat_count
                        FROM booking.confirmed_booking b
                        JOIN booking.checkout c ON c.id = b.checkout_id
                        JOIN booking.booked_seat s ON s.booking_id = b.id
                        WHERE c.owner_id = :owner AND b.id IN (:ids)
                        GROUP BY b.id
                        """)
                .param("owner", owner)
                .param("ids", ids)
                .query((r, n) -> Map.entry(r.getObject(1, UUID.class), r.getInt(2)))
                .list()
                .stream()
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private Header header(ResultSet r) throws SQLException {
        return new Header(
                r.getObject("id", UUID.class),
                r.getObject("checkout_id", UUID.class),
                r.getObject("hold_id", UUID.class),
                r.getObject("confirmed_at", OffsetDateTime.class).toInstant(),
                new BookingResponse.Event(
                        r.getObject("event_id", UUID.class),
                        r.getString("title"),
                        r.getString("venue"),
                        r.getObject("starts_at", OffsetDateTime.class).toInstant()),
                r.getLong("amount_minor"),
                r.getString("currency"),
                cancellation(r));
    }

    private CancellationResponse cancellation(ResultSet r) throws SQLException {
        UUID id = r.getObject("cancellation_id", UUID.class);
        if (id == null) {
            UUID operation = r.getObject("inventory_operation_id", UUID.class);
            if (operation == null) {
                return null;
            }
            String outcome = r.getString("inventory_outcome");
            return new CancellationResponse(
                    operation,
                    r.getObject("id", UUID.class),
                    null,
                    outcome.equals("PENDING") ? "CANCELLING" : outcome,
                    new CancellationResponse.Refund(
                            "NOT_REQUESTED",
                            r.getLong("amount_minor"),
                            r.getString("currency"),
                            null,
                            outcome.equals("ACTION_REQUIRED")),
                    r.getString("inventory_reason"));
        }
        var observed = r.getObject("observed_at", OffsetDateTime.class);
        return new CancellationResponse(
                id,
                r.getObject("id", UUID.class),
                r.getObject("cancelled_at", OffsetDateTime.class).toInstant(),
                "CANCELLED",
                new CancellationResponse.Refund(
                        "REFUNDED".equals(r.getString("observed_status")) ? "REFUNDED" : "PENDING",
                        r.getLong("amount_minor"),
                        r.getString("currency"),
                        observed == null ? null : observed.toInstant(),
                        r.getBoolean("action_required") || r.getBoolean("payment_attention")));
    }

    record Header(
            UUID id,
            UUID checkoutId,
            UUID holdId,
            Instant confirmedAt,
            BookingResponse.Event event,
            long amountMinor,
            String currency,
            CancellationResponse cancellation) {}
}
