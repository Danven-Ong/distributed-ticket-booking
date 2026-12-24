package com.danven.inventory.allocation;

import com.danven.inventory.messaging.MessageContracts.Catalog;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import tools.jackson.databind.ObjectMapper;

import java.time.*;
import java.util.*;

/**
 * One PostgreSQL statement supplies a committed allocation snapshot and one expiry cutoff. Seats are collected in a
 * subquery: joined to the event directly, every seat row would carry and be grouped by the whole snapshot text.
 */
@Repository
public class SeatAvailabilityRepository {
    private final JdbcTemplate db;
    private final ObjectMapper json;

    public SeatAvailabilityRepository(JdbcTemplate db, ObjectMapper json) {
        this.db = db;
        this.json = json;
    }

    public Optional<Snapshot> find(UUID id) {
        var rows =
                db.query(
                        """
 SELECT c.snapshot,statement_timestamp() AS as_of,
 COALESCE((SELECT jsonb_agg(jsonb_build_object('seatId',s->>'id','status',CASE WHEN a.booking_id IS NOT NULL THEN 'BOOKED'
 WHEN h.released_at IS NULL AND h.expires_at>statement_timestamp() THEN 'HELD' ELSE 'AVAILABLE' END)
 ORDER BY s->>'label',s->>'id') FROM jsonb_array_elements(c.snapshot::jsonb->'seats') s
 LEFT JOIN inventory.allocation a ON a.occurrence_id=c.occurrence_id AND a.seat_id=(s->>'id')::uuid
 LEFT JOIN inventory.hold h ON h.id=a.hold_id),'[]'::jsonb)::text AS seats
 FROM inventory.catalog c WHERE c.occurrence_id=?
 """,
                        (r, n) -> {
                            var c = json.readValue(r.getString("snapshot"), Catalog.class);
                            var seats = Arrays.asList(json.readValue(r.getString("seats"), Seat[].class));
                            return new Snapshot(
                                    id, c.startsAt(), r.getObject("as_of", OffsetDateTime.class).toInstant(), seats);
                        },
                        id);
        return rows.stream().findFirst();
    }

    public record Snapshot(UUID occurrenceId, Instant startsAt, Instant asOf, List<Seat> seats) {}

    public record Seat(UUID seatId, String status) {}
}
