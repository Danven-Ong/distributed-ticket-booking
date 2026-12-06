package com.danven.messaging;

import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * SQL for operator requests to acknowledge a lost stream sequence, over the calling service's own
 * {@code messaging.lost_sequence} table. Callers own transactions; this repository never commits or performs network
 * calls.
 */
public class LostSequenceRepository {
    private final JdbcTemplate db;

    /**
     * @param db service-owned datasource access; statements keep a five-second timeout
     */
    public LostSequenceRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * @return whether this service's schema can record acknowledged losses (Reporting, which never waits on gaps,
     *     cannot)
     */
    public boolean available() {
        return db.queryForObject("SELECT to_regclass('messaging.lost_sequence') IS NOT NULL", Boolean.class);
    }

    /**
     * Locks the oldest pending request until the caller's transaction ends; another instance skips it.
     *
     * @return the request, if one is pending and unlocked
     */
    public Optional<Request> claimPending() {
        return db.query(
                        """
                        SELECT producer,aggregate_id,sequence,topic FROM messaging.lost_sequence
                        WHERE acknowledged_at IS NULL AND refusal IS NULL
                        ORDER BY requested_at,producer,aggregate_id,sequence LIMIT 1 FOR UPDATE SKIP LOCKED
                        """,
                        (r, n) ->
                                new Request(
                                        r.getString(1), r.getObject(2, UUID.class), r.getLong(3), r.getString(4)))
                .stream()
                .findFirst();
    }

    /**
     * Reads what the stream's parked messages and quarantine say about the missing sequence, in the caller's
     * transaction (after the stream lock, so the parked rows cannot change underneath).
     *
     * @param request the claimed request
     * @return the evidence the acknowledgement guards check
     */
    public GapEvidence evidence(Request request) {
        return db.queryForObject(
                """
                SELECT min(p.sequence),
                  COALESCE(EXTRACT(EPOCH FROM clock_timestamp()-min(p.parked_at)),0),
                  count(DISTINCT p.topic), min(p.topic),
                  EXISTS(SELECT 1 FROM messaging.quarantine q WHERE q.topic=? AND q.resolved_at IS NULL
                         AND (q.record_key=? OR q.record_key IS NULL))
                FROM messaging.parked_message p WHERE p.producer=? AND p.aggregate_id=? AND p.state='PARKED'
                """,
                (r, n) ->
                        new GapEvidence(
                                (Long) r.getObject(1),
                                r.getDouble(2),
                                r.getInt(3),
                                r.getString(4),
                                r.getBoolean(5)),
                request.topic(),
                request.aggregate().toString(),
                request.source(),
                request.aggregate());
    }

    /**
     * @param request a claimed request whose guards passed; the caller advances the stream in the same transaction
     */
    public void acknowledge(Request request) {
        db.update(
                "UPDATE messaging.lost_sequence SET acknowledged_at=clock_timestamp() WHERE producer=? AND"
                        + " aggregate_id=? AND sequence=? AND acknowledged_at IS NULL",
                request.source(),
                request.aggregate(),
                request.sequence());
    }

    /**
     * @param request a claimed request that failed a guard; re-requesting clears the refusal
     * @param refusal reason shown to the operator, limited to the column length
     */
    public void refuse(Request request, String refusal) {
        db.update(
                "UPDATE messaging.lost_sequence SET refusal=? WHERE producer=? AND aggregate_id=? AND sequence=? AND"
                        + " acknowledged_at IS NULL",
                refusal.substring(0, Math.min(200, refusal.length())),
                request.source(),
                request.aggregate(),
                request.sequence());
    }

    /**
     * Moves a request whose processing failed for an infrastructure reason behind every other pending request, so
     * it cannot hold the others back.
     *
     * @param request the failed request
     */
    public void postpone(Request request) {
        db.update(
                "UPDATE messaging.lost_sequence SET requested_at=clock_timestamp() WHERE producer=? AND aggregate_id=?"
                        + " AND sequence=? AND acknowledged_at IS NULL AND refusal IS NULL",
                request.source(),
                request.aggregate(),
                request.sequence());
    }

    /**
     * @return acknowledged losses and pending requests
     */
    public Map<String, Object> diagnostics() {
        return db.queryForMap(
                """
                SELECT count(*) FILTER (WHERE acknowledged_at IS NOT NULL) AS acknowledged_lost,
                  count(*) FILTER (WHERE acknowledged_at IS NULL AND refusal IS NULL) AS lost_requests_pending
                FROM messaging.lost_sequence
                """);
    }

    /**
     * One operator request.
     *
     * @param source scoped source stream, as the consumer records it
     * @param aggregate source aggregate
     * @param sequence the sequence to acknowledge as lost
     * @param topic the topic the stream's messages arrive on, as the operator saw it
     */
    public record Request(String source, UUID aggregate, long sequence, String topic) {}

    /**
     * What the consumer's own tables show about a missing sequence.
     *
     * @param lowestParked lowest parked sequence of the stream, or null if nothing is parked
     * @param oldestParkedAgeSeconds age of the stream's oldest parked message
     * @param parkedTopics distinct topics among the stream's parked messages
     * @param parkedTopic one of those topics, or null
     * @param unresolvedQuarantine whether an unresolved quarantine row on the topic may be the missing message (its key
     *     is the aggregate, or it predates stored keys)
     */
    public record GapEvidence(
            Long lowestParked,
            double oldestParkedAgeSeconds,
            int parkedTopics,
            String parkedTopic,
            boolean unresolvedQuarantine) {}
}
