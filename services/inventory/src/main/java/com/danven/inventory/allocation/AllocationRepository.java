package com.danven.inventory.allocation;

import static com.danven.inventory.messaging.MessageContracts.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import tools.jackson.databind.ObjectMapper;

import java.util.*;

/** Durable business-operation identities, independent of Kafka delivery receipts. */
@Repository
public class AllocationRepository {
    private final JdbcTemplate db;
    private final ObjectMapper json;

    public AllocationRepository(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    public void lock(UUID operation) {
        db.queryForList("SELECT pg_advisory_xact_lock(hashtextextended(?,0))", operation.toString());
    }

    public Optional<Outcome> find(UUID id) {
        return db
                .query(
                        "SELECT owner_id,kind,binding,result FROM inventory.operation WHERE id=?",
                        (r, n) ->
                                new Outcome(
                                        r.getObject(1, UUID.class),
                                        r.getString(2),
                                        r.getString(3),
                                        json.readValue(r.getString(4), Payload.class)),
                        id)
                .stream()
                .findFirst();
    }

    public void save(UUID id, UUID owner, String kind, String binding, Payload result) {
        db.update(
                "INSERT INTO inventory.operation(id,owner_id,kind,binding,result) VALUES (?,?,?,?,?)",
                id,
                owner,
                kind,
                binding,
                json.writeValueAsString(result));
    }

    public record Outcome(UUID owner, String kind, String binding, Payload result) {}
}
