package com.danven.inventory.allocation;

import static com.danven.inventory.messaging.MessageContracts.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import tools.jackson.databind.ObjectMapper;

import java.time.*;
import java.util.*;

/** Inventory-owned holds and sorted seat locks; caller owns the transaction. */
@Repository
public class HoldRepository {
    private final JdbcTemplate db;
    private final ObjectMapper json;

    public HoldRepository(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    public Instant now() {
        return db.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
    }

    public boolean active() {
        return Boolean.TRUE.equals(
                db.queryForObject("SELECT active FROM inventory.authority WHERE singleton", Boolean.class));
    }

    public void limits() {
        db.execute("SET LOCAL lock_timeout='2s'");
        db.execute("SET LOCAL statement_timeout='5s'");
    }

    public void lock(UUID hold) {
        db.queryForList("SELECT id FROM inventory.hold WHERE id=? FOR UPDATE", hold);
    }

    public Optional<Catalog> catalog(UUID occurrence) {
        var rows =
                db.queryForList(
                        "SELECT snapshot FROM inventory.catalog WHERE occurrence_id=? FOR SHARE",
                        String.class,
                        occurrence);
        return rows.stream().findFirst().map(s -> json.readValue(s, Catalog.class));
    }

    public String catalogHash(UUID occurrence) {
        return db.queryForObject(
                "SELECT content_hash FROM inventory.catalog WHERE occurrence_id=?", String.class, occurrence);
    }

    public void initialize(Catalog catalog) {
        db.update(
                "INSERT INTO inventory.allocation(occurrence_id,seat_id) SELECT ?,(s->>'id')::uuid FROM jsonb_array_elements(?::jsonb->'seats') s ORDER BY s->>'id' ON CONFLICT DO NOTHING",
                catalog.occurrenceId(),
                json.writeValueAsString(catalog));
    }

    public List<UUID> lockSeats(UUID occurrence, List<UUID> seats) {
        var result = new ArrayList<UUID>();
        for (UUID seat : seats.stream().sorted(Comparator.comparing(UUID::toString)).toList()) {
            result.addAll(
                    db.queryForList(
                            "SELECT seat_id FROM inventory.allocation WHERE occurrence_id=? AND seat_id=? FOR UPDATE",
                            UUID.class,
                            occurrence,
                            seat));
        }
        return result;
    }

    public boolean occupied(UUID occurrence, List<UUID> seats, Instant now) {
        for (var seat : seats) {
            if (Boolean.TRUE.equals(
                    db.queryForObject(
                            """
 SELECT EXISTS(SELECT 1 FROM inventory.allocation a LEFT JOIN inventory.hold h ON h.id=a.hold_id
 WHERE a.occurrence_id=? AND a.seat_id=? AND (a.booking_id IS NOT NULL OR (h.released_at IS NULL AND h.expires_at>?)))
 """,
                            Boolean.class,
                            occurrence,
                            seat,
                            utc(now)))) {
                return true;
            }
        }
        return false;
    }

    public void create(Allocation a, long version, String hash, Instant now, Instant expiry, Catalog c) {
        db.update(
                "INSERT INTO inventory.hold(id,owner_id,occurrence_id,created_at,expires_at,catalog_version,content_hash) VALUES (?,?,?,?,?,?,?)",
                a.holdId(),
                a.ownerId(),
                a.occurrenceId(),
                utc(now),
                utc(expiry),
                version,
                hash);
        for (UUID seat : a.seatIds()) {
            long price = c.seats().stream().filter(s -> s.id().equals(seat)).findFirst().orElseThrow().priceMinor();
            db.update("INSERT INTO inventory.hold_seat VALUES (?,?,?,?)", a.holdId(), a.occurrenceId(), seat, price);
            db.update(
                    "UPDATE inventory.allocation SET hold_id=?,booking_id=NULL WHERE occurrence_id=? AND seat_id=?",
                    a.holdId(),
                    a.occurrenceId(),
                    seat);
        }
    }

    public Optional<HoldView> find(UUID owner, UUID hold) {
        var rows =
                db.query(
                        """
 SELECT *,statement_timestamp() AS as_of, CASE WHEN cancelled_at IS NOT NULL THEN 'CANCELLED'
 WHEN booking_id IS NOT NULL THEN 'CONFIRMED' WHEN released_at>=expires_at THEN 'EXPIRED' WHEN released_at IS NOT NULL THEN 'RELEASED'
 WHEN expires_at<=statement_timestamp() THEN 'EXPIRED' ELSE 'ACTIVE' END AS status
 FROM inventory.hold WHERE id=? AND owner_id=?
 """,
                        (r, n) ->
                                new HoldView(
                                        hold,
                                        owner,
                                        r.getObject("occurrence_id", UUID.class),
                                        List.of(),
                                        r.getString("status"),
                                        r.getObject("created_at", OffsetDateTime.class).toInstant(),
                                        r.getObject("expires_at", OffsetDateTime.class).toInstant(),
                                        r.getLong("catalog_version"),
                                        r.getString("content_hash"),
                                        List.of(),
                                        r.getObject("as_of", OffsetDateTime.class).toInstant()),
                        hold,
                        owner);
        if (rows.isEmpty()) {
            return Optional.empty();
        }
        var h = rows.getFirst();
        var prices =
                db.query(
                        "SELECT seat_id,price_minor FROM inventory.hold_seat WHERE hold_id=? ORDER BY seat_id",
                        (r, n) -> new Price(r.getObject(1, UUID.class), r.getLong(2)),
                        hold);
        return Optional.of(
                new HoldView(
                        h.id(),
                        h.ownerId(),
                        h.occurrenceId(),
                        prices.stream().map(Price::seatId).toList(),
                        h.status(),
                        h.createdAt(),
                        h.expiresAt(),
                        h.catalogVersion(),
                        h.contentHash(),
                        prices,
                        h.asOf()));
    }

    public boolean owned(HoldView h) {
        return Boolean.TRUE.equals(
                db.queryForObject(
                        """
 SELECT NOT EXISTS(SELECT 1 FROM inventory.hold_seat s LEFT JOIN inventory.allocation a
 ON a.occurrence_id=s.occurrence_id AND a.seat_id=s.seat_id
 WHERE s.hold_id=? AND (a.hold_id IS DISTINCT FROM s.hold_id OR a.booking_id IS NOT NULL))
 """,
                        Boolean.class,
                        h.id()));
    }

    public boolean purchased(Allocation a) {
        return Boolean.TRUE.equals(
                db.queryForObject(
                        "SELECT EXISTS(SELECT 1 FROM inventory.hold WHERE id=? AND owner_id=? AND checkout_id=? AND booking_id=? AND payment_id=?)",
                        Boolean.class,
                        a.holdId(),
                        a.ownerId(),
                        a.checkoutId(),
                        a.bookingId(),
                        a.paymentId()));
    }

    public boolean bookingOwned(Allocation a, int count) {
        return db.queryForObject(
                        "SELECT count(*) FROM inventory.allocation WHERE booking_id=? AND occurrence_id=?",
                        Integer.class,
                        a.bookingId(),
                        a.occurrenceId())
                == count;
    }

    public void lockMembership(UUID hold) {
        var h = db.queryForObject("SELECT owner_id FROM inventory.hold WHERE id=?", UUID.class, hold);
        var view = find(h, hold).orElseThrow();
        lockSeats(view.occurrenceId(), view.seatIds());
    }

    public boolean hasHolds(UUID occurrence) {
        return Boolean.TRUE.equals(
                db.queryForObject(
                        "SELECT EXISTS(SELECT 1 FROM inventory.hold WHERE occurrence_id=?)",
                        Boolean.class,
                        occurrence));
    }

    public void release(UUID hold, Instant now) {
        db.update("UPDATE inventory.hold SET released_at=COALESCE(released_at,?) WHERE id=?", utc(now), hold);
        db.update("UPDATE inventory.allocation SET hold_id=NULL WHERE hold_id=?", hold);
    }

    public void finalizeHold(Allocation a) {
        db.update(
                "UPDATE inventory.hold SET booking_id=?,checkout_id=?,payment_id=? WHERE id=?",
                a.bookingId(),
                a.checkoutId(),
                a.paymentId(),
                a.holdId());
        db.update(
                "INSERT INTO inventory.purchase_seat SELECT ?,occurrence_id,seat_id,hold_id FROM inventory.hold_seat WHERE hold_id=?",
                a.bookingId(),
                a.holdId());
        db.update(
                "UPDATE inventory.allocation SET hold_id=NULL,booking_id=? WHERE hold_id=?", a.bookingId(), a.holdId());
    }

    public void cancel(Allocation a, Instant now) {
        db.update("UPDATE inventory.hold SET cancelled_at=? WHERE id=?", utc(now), a.holdId());
        db.update("UPDATE inventory.allocation SET booking_id=NULL WHERE booking_id=?", a.bookingId());
    }

    public List<UUID> expired() {
        return db.queryForList(
                "SELECT id FROM inventory.hold WHERE expires_at<=clock_timestamp() AND released_at IS NULL AND booking_id IS NULL ORDER BY expires_at LIMIT 1 FOR UPDATE SKIP LOCKED",
                UUID.class);
    }

    public static OffsetDateTime utc(Instant time) {
        return time.atOffset(ZoneOffset.UTC);
    }
}
