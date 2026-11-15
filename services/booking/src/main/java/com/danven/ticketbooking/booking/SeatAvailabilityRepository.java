package com.danven.ticketbooking.booking;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** One statement gives the whole layout one committed snapshot and one database expiry cutoff. */
@Repository
class SeatAvailabilityRepository {
    private final JdbcClient jdbc;

    SeatAvailabilityRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    Optional<SeatAvailabilityResponse> find(UUID occurrenceId) {
        return jdbc.sql(
                        """
                        SELECT e.id AS occurrence_id, e.starts_at, statement_timestamp() AS as_of,
                               s.id AS seat_id,
                               CASE WHEN i.booking_id IS NOT NULL THEN 'BOOKED'
                                    WHEN h.released_at IS NULL AND h.expires_at > statement_timestamp()
                                        THEN 'HELD'
                                    ELSE 'AVAILABLE' END AS status
                        FROM catalog.event_occurrence e
                        LEFT JOIN catalog.seat s ON s.occurrence_id = e.id
                        LEFT JOIN booking.seat_inventory i
                            ON i.occurrence_id = s.occurrence_id AND i.seat_id = s.id
                        LEFT JOIN booking.hold h ON h.id = i.hold_id
                        WHERE e.id = :id
                        ORDER BY s.label, s.id
                        """)
                .param("id", occurrenceId)
                .query(
                        rs -> {
                            if (!rs.next()) {
                                return Optional.empty();
                            }
                            var startsAt = rs.getObject("starts_at", OffsetDateTime.class).toInstant();
                            var asOf = rs.getObject("as_of", OffsetDateTime.class).toInstant();
                            var seats = new ArrayList<SeatAvailabilityResponse.Seat>();
                            do {
                                UUID seat = rs.getObject("seat_id", UUID.class);
                                if (seat != null) {
                                    seats.add(
                                            new SeatAvailabilityResponse.Seat(
                                                    seat,
                                                    SeatAvailabilityResponse.Status.valueOf(rs.getString("status"))));
                                }
                            } while (rs.next());
                            return Optional.of(
                                    new SeatAvailabilityResponse(occurrenceId, startsAt, asOf, List.copyOf(seats)));
                        });
    }
}
