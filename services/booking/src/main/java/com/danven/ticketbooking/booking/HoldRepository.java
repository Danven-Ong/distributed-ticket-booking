package com.danven.ticketbooking.booking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.*;
import java.util.*;

/** Booking's hold observation and immutable membership, never live seat allocation. */
@Repository
class HoldRepository {
    private final JdbcTemplate db;

    HoldRepository(JdbcTemplate db) {
        this.db = db;
    }

    void limitWaits() {
        db.execute("SET LOCAL lock_timeout='2s'");
        db.execute("SET LOCAL statement_timeout='5s'");
    }

    Instant now() {
        return db.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
    }

    Optional<Instant> eventStart(UUID occurrence) {
        return db
                .queryForList(
                        "SELECT starts_at FROM catalog.event_occurrence WHERE id=?", OffsetDateTime.class, occurrence)
                .stream()
                .findFirst()
                .map(OffsetDateTime::toInstant);
    }

    Optional<Existing> findKey(UUID owner, String key) {
        return db
                .query(
                        "SELECT id,occurrence_id,request_seats FROM booking.hold WHERE owner_id=? AND idempotency_key=?",
                        (r, n) -> new Existing(r.getObject(1, UUID.class), r.getObject(2, UUID.class), r.getString(3)),
                        owner,
                        key)
                .stream()
                .findFirst();
    }

    Optional<HoldResponse> find(UUID owner, UUID id, boolean lock) {
        return db
                .query(
                        """
 SELECT *,CASE WHEN EXISTS(SELECT 1 FROM booking.confirmed_booking b JOIN booking.cancellation x ON x.booking_id=b.id WHERE b.hold_id=h.id) THEN 'CANCELLED'
 WHEN EXISTS(SELECT 1 FROM booking.confirmed_booking b WHERE b.hold_id=h.id) THEN 'CONFIRMED'
 WHEN released_at IS NOT NULL THEN 'RELEASED' WHEN expires_at<=clock_timestamp() THEN 'EXPIRED' ELSE 'ACTIVE' END AS status
 FROM booking.hold h WHERE owner_id=? AND id=?
 """
                                + (lock ? " FOR UPDATE" : ""),
                        (r, n) ->
                                new HoldResponse(
                                        id,
                                        r.getObject("occurrence_id", UUID.class),
                                        members(id),
                                        r.getString("status"),
                                        r.getObject("created_at", OffsetDateTime.class).toInstant(),
                                        r.getObject("expires_at", OffsetDateTime.class).toInstant()),
                        owner,
                        id)
                .stream()
                .findFirst();
    }

    List<UUID> members(UUID id) {
        return db.queryForList(
                "SELECT seat_id FROM booking.hold_seat WHERE hold_id=? ORDER BY seat_id", UUID.class, id);
    }

    void project(HoldView h, String key) {
        db.update(
                """
 INSERT INTO booking.hold(id,owner_id,occurrence_id,idempotency_key,request_seats,created_at,expires_at,catalog_version,content_hash)
 VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET catalog_version=EXCLUDED.catalog_version,content_hash=EXCLUDED.content_hash
 """,
                h.id(),
                h.ownerId(),
                h.occurrenceId(),
                key,
                h.seatIds().stream()
                        .sorted(Comparator.comparing(UUID::toString))
                        .map(UUID::toString)
                        .collect(java.util.stream.Collectors.joining(",")),
                utc(h.createdAt()),
                utc(h.expiresAt()),
                h.catalogVersion(),
                h.contentHash());
        for (var seat : h.seatIds()) {
            db.update(
                    "INSERT INTO booking.hold_seat VALUES (?,?,?) ON CONFLICT DO NOTHING",
                    h.id(),
                    h.occurrenceId(),
                    seat);
        }
    }

    void released(UUID id) {
        db.update("UPDATE booking.hold SET released_at=COALESCE(released_at,clock_timestamp()) WHERE id=?", id);
    }

    Binding binding(UUID hold) {
        return db.queryForObject(
                "SELECT catalog_version,content_hash FROM booking.hold WHERE id=?",
                (r, n) -> new Binding(r.getLong(1), r.getString(2)),
                hold);
    }

    static OffsetDateTime utc(Instant t) {
        return t.atOffset(ZoneOffset.UTC);
    }

    record Binding(long version, String hash) {}

    record Existing(UUID id, UUID occurrence, String seats) {}
}
