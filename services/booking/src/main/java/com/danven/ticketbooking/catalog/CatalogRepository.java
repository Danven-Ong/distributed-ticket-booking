package com.danven.ticketbooking.catalog;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Catalog browsing and publication persistence; transaction boundaries belong to CatalogService. */
@Repository
class CatalogRepository {
    private static final RowMapper<EventResponse> EVENT_MAPPER =
            (rs, row) ->
                    new EventResponse(
                            rs.getObject("id", UUID.class),
                            rs.getString("title"),
                            rs.getString("venue"),
                            rs.getObject("starts_at", OffsetDateTime.class).toInstant(),
                            rs.getString("currency"));

    private final JdbcClient jdbc;

    CatalogRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Uses ID as a tie-breaker so equal start times have deterministic pagination order. */
    List<EventResponse> findEvents(int limit, int offset) {
        return jdbc.sql(
                        """
                SELECT id, title, venue, starts_at, currency
                FROM catalog.event_occurrence
                ORDER BY starts_at, id LIMIT :limit OFFSET :offset
                """)
                .param("limit", limit)
                .param("offset", offset)
                .query(EVENT_MAPPER)
                .list();
    }

    /** Returns empty for an unknown occurrence; the HTTP layer chooses the resulting status code. */
    Optional<EventResponse> findEvent(UUID id) {
        return jdbc.sql(
                        """
                SELECT id, title, venue, starts_at, currency
                FROM catalog.event_occurrence WHERE id = :id
                """)
                .param("id", id)
                .query(EVENT_MAPPER)
                .optional();
    }

    /** Returns definitions in label order. The caller distinguishes a missing event from an empty layout. */
    List<SeatResponse> findSeats(UUID occurrenceId) {
        return jdbc.sql(
                        """
                SELECT id, label, price_minor FROM catalog.seat
                WHERE occurrence_id = :id ORDER BY label, id
                """)
                .param("id", occurrenceId)
                .query(
                        (rs, row) ->
                                new SeatResponse(
                                        rs.getObject("id", UUID.class),
                                        rs.getString("label"),
                                        rs.getLong("price_minor")))
                .list();
    }

    /**
     * Locks the occurrence to serialize publication with definition edits.
     *
     * @param id occurrence identity
     * @return the locked event, or empty if absent; caller owns the transaction
     */
    Optional<EventResponse> lockEvent(UUID id) {
        return jdbc.sql(
                        "SELECT id,title,venue,starts_at,currency FROM catalog.event_occurrence WHERE id=:id FOR UPDATE")
                .param("id", id)
                .query(EVENT_MAPPER)
                .optional();
    }

    /**
     * @param occurrenceId occurrence whose snapshot is being published
     * @return seat definitions in immutable UUID order for canonical serialization
     */
    List<SeatResponse> publicationSeats(UUID occurrenceId) {
        return jdbc.sql("SELECT id,label,price_minor FROM catalog.seat WHERE occurrence_id=:id ORDER BY id")
                .param("id", occurrenceId)
                .query(
                        (rs, row) ->
                                new SeatResponse(
                                        rs.getObject("id", UUID.class),
                                        rs.getString("label"),
                                        rs.getLong("price_minor")))
                .list();
    }

    /**
     * @return fresh database time after any lock waits
     */
    Instant now() {
        return jdbc.sql("SELECT clock_timestamp()")
                .query((rs, row) -> rs.getObject(1, OffsetDateTime.class).toInstant())
                .single();
    }

    /**
     * @param occurrenceId publication identity
     * @param lock whether to lock the row for a state transition
     * @return saved publication and its original message binding, or empty if unpublished
     */
    Optional<Publication> findPublication(UUID occurrenceId, boolean lock) {
        return jdbc.sql(
                        "SELECT occurrence_id,version,content_hash,status,reason,ready_at,message_id FROM catalog.publication WHERE occurrence_id=:id"
                                + (lock ? " FOR UPDATE" : ""))
                .param("id", occurrenceId)
                .query(
                        (rs, row) -> {
                            var ready = rs.getObject("ready_at", OffsetDateTime.class);
                            return new Publication(
                                    rs.getObject("occurrence_id", UUID.class),
                                    rs.getLong("version"),
                                    rs.getString("content_hash"),
                                    rs.getString("status"),
                                    rs.getString("reason"),
                                    ready == null ? null : ready.toInstant(),
                                    rs.getObject("message_id", UUID.class));
                        })
                .optional();
    }

    /**
     * Persists the publication in the caller's transaction alongside its outgoing message.
     *
     * @param occurrenceId occurrence being frozen
     * @param version positive snapshot version
     * @param hash canonical snapshot fingerprint
     * @param snapshot immutable serialized definitions
     * @param messageId original publication message/operation identity
     */
    void savePublication(UUID occurrenceId, long version, String hash, String snapshot, UUID messageId) {
        jdbc.sql(
                        "INSERT INTO catalog.publication(occurrence_id,version,content_hash,snapshot,message_id,status) VALUES (:id,:version,:hash,:snapshot,:message,'PUBLISHING')")
                .param("id", occurrenceId)
                .param("version", version)
                .param("hash", hash)
                .param("snapshot", snapshot)
                .param("message", messageId)
                .update();
    }

    /**
     * @param occurrenceId locked publication identity
     * @param status validated readiness/rejection state
     * @param reason optional installation rejection code
     */
    void updateReadiness(UUID occurrenceId, String status, String reason) {
        jdbc.sql(
                        "UPDATE catalog.publication SET status=:status,reason=:reason,ready_at=CASE WHEN :status='INVENTORY_READY' THEN COALESCE(ready_at,clock_timestamp()) ELSE ready_at END WHERE occurrence_id=:id")
                .param("status", status)
                .param("reason", reason)
                .param("id", occurrenceId)
                .update();
    }

    /** Stored publication fields; messageId binds incoming acknowledgements to the original request. */
    record Publication(
            UUID occurrenceId,
            long version,
            String contentHash,
            String status,
            String reason,
            Instant readyAt,
            UUID messageId) {}
}
