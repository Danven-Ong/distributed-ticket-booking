package com.danven.ticketbooking.booking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import tools.jackson.databind.ObjectMapper;

import java.time.*;
import java.util.*;

/** Booking-owned operation intents and observations; never queries Inventory's database. */
@Repository
public class InventoryWorkflowRepository {
    private final JdbcTemplate db;
    private final ObjectMapper json;

    public InventoryWorkflowRepository(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    public Instant now() {
        return db.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
    }

    public void lockOwner(UUID owner) {
        db.queryForList("SELECT id FROM auth.account WHERE id=? FOR UPDATE", owner);
    }

    public Optional<Operation> get(UUID id, boolean lock) {
        return db
                .query(
                        "SELECT * FROM booking.inventory_operation WHERE id=?" + (lock ? " FOR UPDATE" : ""),
                        (r, n) ->
                                new Operation(
                                        id,
                                        r.getObject("owner_id", UUID.class),
                                        r.getString("kind"),
                                        r.getString("request_key"),
                                        r.getString("aggregate_type"),
                                        r.getObject("aggregate_id", UUID.class),
                                        r.getLong("catalog_version"),
                                        r.getString("content_hash"),
                                        json.readValue(r.getString("command"), Allocation.class),
                                        r.getString("outcome"),
                                        r.getString("reason"),
                                        r.getString("result"),
                                        r.getInt("query_count")),
                        id)
                .stream()
                .findFirst();
    }

    public Optional<Operation> key(UUID owner, String kind, String key) {
        return db
                .queryForList(
                        "SELECT id FROM booking.inventory_operation WHERE owner_id=? AND kind=? AND request_key=?",
                        UUID.class,
                        owner,
                        kind,
                        key)
                .stream()
                .findFirst()
                .flatMap(id -> get(id, false));
    }

    public Optional<Operation> purchase(String kind, UUID id) {
        return db
                .queryForList(
                        "SELECT id FROM booking.inventory_operation WHERE kind=? AND "
                                + (kind.equals("FinalizeAllocation") ? "checkout_id" : "booking_id")
                                + "=?",
                        UUID.class,
                        kind,
                        id)
                .stream()
                .findFirst()
                .flatMap(op -> get(op, false));
    }

    public void insert(
            UUID id,
            UUID owner,
            String kind,
            String key,
            String stream,
            UUID aggregate,
            long version,
            String hash,
            Allocation a) {
        db.update(
                """
 INSERT INTO booking.inventory_operation(id,owner_id,kind,request_key,aggregate_type,aggregate_id,hold_id,checkout_id,booking_id,catalog_version,content_hash,command,requested_at)
 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
 """,
                id,
                owner,
                kind,
                key,
                stream,
                aggregate,
                a.holdId(),
                a.checkoutId(),
                a.bookingId(),
                version,
                hash,
                json.writeValueAsString(a),
                HoldRepository.utc(a.requestedAt()));
    }

    public Publication publication(UUID occurrence) {
        var rows =
                db.query(
                        "SELECT version,content_hash,status FROM catalog.publication WHERE occurrence_id=?",
                        (r, n) -> new Publication(r.getLong(1), r.getString(2), r.getString(3)),
                        occurrence);
        return rows.isEmpty() ? null : rows.getFirst();
    }

    public void outcome(UUID id, Payload p) {
        db.update(
                "UPDATE booking.inventory_operation SET outcome=?,reason=?,result=? WHERE id=?",
                p.outcome(),
                p.reason(),
                json.writeValueAsString(p),
                id);
    }

    public List<UUID> due() {
        return db.queryForList(
                "SELECT id FROM booking.inventory_operation WHERE outcome='PENDING' AND next_query_at<=clock_timestamp() ORDER BY next_query_at LIMIT 1 FOR UPDATE SKIP LOCKED",
                UUID.class);
    }

    public void queried(UUID id) {
        db.update(
                "UPDATE booking.inventory_operation SET query_count=query_count+1,next_query_at=clock_timestamp()+interval '5 seconds' WHERE id=?",
                id);
    }

    public void attention(UUID id) {
        db.update(
                "UPDATE booking.inventory_operation SET outcome='ACTION_REQUIRED',reason='RECONCILIATION_BUDGET_EXHAUSTED' WHERE id=?",
                id);
    }

    public record Publication(long version, String hash, String status) {}

    public record Operation(
            UUID id,
            UUID owner,
            String kind,
            String key,
            String stream,
            UUID aggregate,
            long version,
            String hash,
            Allocation command,
            String outcome,
            String reason,
            String result,
            int queries) {}
}
