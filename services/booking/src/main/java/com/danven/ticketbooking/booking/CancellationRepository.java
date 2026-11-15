package com.danven.ticketbooking.booking;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import java.util.UUID;

/** Booking-owned cancellation decisions and customer retry bindings, never financial execution. */
@Repository
class CancellationRepository {
    private final JdbcClient jdbc;

    CancellationRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    Optional<UUID> binding(UUID owner, String key) {
        return jdbc.sql(
                        "SELECT booking_id FROM booking.cancellation_request WHERE owner_id=:owner AND request_key=:key")
                .param("owner", owner)
                .param("key", key)
                .query(UUID.class)
                .optional();
    }

    void bind(UUID owner, String key, UUID booking) {
        jdbc.sql("INSERT INTO booking.cancellation_request VALUES (:owner,:key,:booking) ON CONFLICT DO NOTHING")
                .param("owner", owner)
                .param("key", key)
                .param("booking", booking)
                .update();
    }

    boolean allocated(UUID booking, int seats) {
        return jdbc.sql("SELECT count(*)=:seats FROM booking.seat_inventory WHERE booking_id=:id")
                .param("seats", seats)
                .param("id", booking)
                .query(Boolean.class)
                .single();
    }

    void cancel(UUID booking, Instant now) {
        jdbc.sql("INSERT INTO booking.cancellation(id,booking_id,cancelled_at) VALUES (:id,:booking,:now)")
                .param("id", UUID.randomUUID())
                .param("booking", booking)
                .param("now", now.atOffset(ZoneOffset.UTC))
                .update();
    }

    int release(UUID booking) {
        return jdbc.sql("UPDATE booking.seat_inventory SET booking_id=NULL WHERE booking_id=:id")
                .param("id", booking)
                .update();
    }
}
