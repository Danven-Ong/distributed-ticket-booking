package com.danven.ticketbooking.booking;

import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Explicit SQL for holds; callers own the transaction and lock order. */
@Repository
class HoldRepository {
    private final JdbcClient jdbc;

    HoldRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Limits each lock wait and statement; these are guardrails, not throughput targets. */
    void limitWaits() {
        jdbc.sql("SET LOCAL lock_timeout = '2s'").update();
        jdbc.sql("SET LOCAL statement_timeout = '5s'").update();
    }

    Optional<Instant> eventStart(UUID occurrence) {
        return jdbc.sql("SELECT starts_at FROM catalog.event_occurrence WHERE id = :id")
                .param("id", occurrence)
                .query((rs, row) -> rs.getObject(1, OffsetDateTime.class).toInstant())
                .optional();
    }

    /** Unique owner/key insertion serializes concurrent duplicates across app instances. Rollback consumes no key. */
    boolean claim(UUID id, UUID owner, UUID occurrence, String key, String seats) {
        return jdbc.sql(
                                """
                INSERT INTO booking.hold(id, owner_id, occurrence_id, idempotency_key, request_seats, created_at, expires_at)
                VALUES (:id, :owner, :occurrence, :key, :seats, clock_timestamp(), clock_timestamp() + interval '5 minutes')
                ON CONFLICT (owner_id, idempotency_key) DO NOTHING
                """)
                        .param("id", id)
                        .param("owner", owner)
                        .param("occurrence", occurrence)
                        .param("key", key)
                        .param("seats", seats)
                        .update()
                == 1;
    }

    Optional<Existing> findKey(UUID owner, String key) {
        return jdbc.sql(
                        "SELECT id, occurrence_id, request_seats FROM booking.hold WHERE owner_id=:owner AND idempotency_key=:key")
                .param("owner", owner)
                .param("key", key)
                .query(
                        (rs, row) ->
                                new Existing(
                                        rs.getObject("id", UUID.class),
                                        rs.getObject("occurrence_id", UUID.class),
                                        rs.getString("request_seats")))
                .optional();
    }

    /** Supports seats added after V4, including demo seeds; insertion uses the same order as allocation. */
    void initializeInventory(UUID occurrence, List<UUID> seats) {
        jdbc.sql(
                        """
                INSERT INTO booking.seat_inventory(occurrence_id, seat_id)
                SELECT occurrence_id, id FROM catalog.seat WHERE occurrence_id=:occurrence AND id IN (:seats)
                ORDER BY id ON CONFLICT DO NOTHING
                """)
                .param("occurrence", occurrence)
                .param("seats", seats)
                .update();
    }

    /** Locks immutable seat keys in PostgreSQL UUID order. Never locks a previous hold row. */
    List<UUID> lockSeats(UUID occurrence, List<UUID> seats) {
        return jdbc.sql(
                        """
                SELECT i.seat_id FROM booking.seat_inventory i
                WHERE i.occurrence_id=:occurrence AND i.seat_id IN (:seats)
                ORDER BY i.seat_id FOR UPDATE OF i
                """)
                .param("occurrence", occurrence)
                .param("seats", seats)
                .query(UUID.class)
                .list();
    }

    /** A fresh READ COMMITTED snapshot after locking sees the hold committed by a previous lock holder. */
    boolean occupied(UUID occurrence, List<UUID> seats, Instant now) {
        return jdbc.sql(
                        """
                SELECT EXISTS (SELECT 1 FROM booking.seat_inventory i LEFT JOIN booking.hold h ON h.id=i.hold_id
                WHERE i.occurrence_id=:occurrence AND i.seat_id IN (:seats)
                  AND (i.booking_id IS NOT NULL OR (h.released_at IS NULL AND h.expires_at > :now)))
                """)
                .param("occurrence", occurrence)
                .param("seats", seats)
                .param("now", now.atOffset(java.time.ZoneOffset.UTC))
                .query(Boolean.class)
                .single();
    }

    Instant now() {
        return jdbc.sql("SELECT clock_timestamp()")
                .query((rs, row) -> rs.getObject(1, OffsetDateTime.class).toInstant())
                .single();
    }

    void allocate(UUID id, UUID occurrence, List<UUID> seats, Instant now, Instant expiry) {
        jdbc.sql("UPDATE booking.hold SET created_at=:now, expires_at=:expiry WHERE id=:id")
                .param("now", now.atOffset(java.time.ZoneOffset.UTC))
                .param("expiry", expiry.atOffset(java.time.ZoneOffset.UTC))
                .param("id", id)
                .update();
        for (UUID seat : seats) {
            jdbc.sql("INSERT INTO booking.hold_seat(hold_id, occurrence_id, seat_id) VALUES (:id,:occurrence,:seat)")
                    .param("id", id)
                    .param("occurrence", occurrence)
                    .param("seat", seat)
                    .update();
        }
        jdbc.sql(
                        "UPDATE booking.seat_inventory SET hold_id=:id WHERE occurrence_id=:occurrence AND seat_id IN (:seats)")
                .param("id", id)
                .param("occurrence", occurrence)
                .param("seats", seats)
                .update();
    }

    Optional<HoldResponse> find(UUID owner, UUID id, boolean lock) {
        return jdbc.sql(
                        """
                SELECT id, occurrence_id, created_at, expires_at,
                    CASE WHEN EXISTS (SELECT 1 FROM booking.confirmed_booking b JOIN booking.cancellation x ON x.booking_id=b.id WHERE b.hold_id=booking.hold.id) THEN 'CANCELLED'
                         WHEN EXISTS (SELECT 1 FROM booking.confirmed_booking b WHERE b.hold_id=booking.hold.id) THEN 'CONFIRMED'
                         WHEN released_at IS NOT NULL THEN 'RELEASED'
                         WHEN expires_at <= clock_timestamp() THEN 'EXPIRED' ELSE 'ACTIVE' END AS status
                FROM booking.hold WHERE id=:id AND owner_id=:owner
                """
                                + (lock ? " FOR UPDATE" : ""))
                .param("id", id)
                .param("owner", owner)
                .query(
                        (rs, row) ->
                                new HoldResponse(
                                        id,
                                        rs.getObject("occurrence_id", UUID.class),
                                        List.of(),
                                        rs.getString("status"),
                                        rs.getObject("created_at", OffsetDateTime.class).toInstant(),
                                        rs.getObject("expires_at", OffsetDateTime.class).toInstant()))
                .optional()
                .map(
                        h ->
                                new HoldResponse(
                                        h.id(),
                                        h.occurrenceId(),
                                        members(id),
                                        h.status(),
                                        h.createdAt(),
                                        h.expiresAt()));
    }

    private List<UUID> members(UUID id) {
        return jdbc.sql("SELECT seat_id FROM booking.hold_seat WHERE hold_id=:id ORDER BY seat_id")
                .param("id", id)
                .query(UUID.class)
                .list();
    }

    /** Caller locks hold and seats before reading fresh lifecycle and pointer ownership. */
    boolean activeAndOwned(UUID owner, UUID id) {
        return jdbc.sql(
                        """
                SELECT h.released_at IS NULL AND h.expires_at > clock_timestamp()
                  AND NOT EXISTS (SELECT 1 FROM booking.hold_seat s
                    LEFT JOIN booking.seat_inventory i ON i.occurrence_id=s.occurrence_id AND i.seat_id=s.seat_id
                    WHERE s.hold_id=h.id AND (i.hold_id IS DISTINCT FROM h.id OR i.booking_id IS NOT NULL))
                FROM booking.hold h WHERE h.id=:id AND h.owner_id=:owner
                """)
                .param("id", id)
                .param("owner", owner)
                .query(Boolean.class)
                .single();
    }

    /** Caller locks the hold, then all its original seats; the predicate fences stale release work. */
    void release(HoldResponse hold) {
        lockSeats(hold.occurrenceId(), hold.seatIds());
        jdbc.sql(
                        """
                UPDATE booking.hold SET released_at=clock_timestamp()
                WHERE id=:id AND released_at IS NULL AND expires_at > clock_timestamp()
                """)
                .param("id", hold.id())
                .update();
        jdbc.sql("UPDATE booking.seat_inventory SET hold_id=NULL WHERE hold_id=:id").param("id", hold.id()).update();
    }

    record Existing(UUID id, UUID occurrence, String seats) {}
}
