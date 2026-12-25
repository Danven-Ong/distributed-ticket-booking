package com.danven.messaging;

import com.danven.messaging.telemetry.MessageTracing;
import org.springframework.jdbc.core.JdbcTemplate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

/**
 * Parking SQL over the calling service's own {@code messaging.parked_message} table. Callers own transactions; this
 * repository never commits or performs network calls.
 */
public class ParkedMessageRepository {
    private final JdbcTemplate db;
    private final MessageTracing tracing;

    /**
     * @param db service-owned datasource access; parking statements keep a five-second timeout
     */
    public ParkedMessageRepository(JdbcTemplate db) {
        this(db, MessageTracing.noop());
    }

    /**
     * @param db service datasource access
     * @param tracing source of the parking span's context, stored with each parked row
     */
    public ParkedMessageRepository(JdbcTemplate db, MessageTracing tracing) {
        this.tracing = tracing;
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * @return whether this service's schema can park messages (Reporting, which never waits on gaps, cannot)
     */
    public boolean available() {
        return db.queryForObject("SELECT to_regclass('messaging.parked_message') IS NOT NULL", Boolean.class);
    }

    /**
     * @param gap the waiting message and its stream
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param key original Kafka key
     * @param raw exact original bytes
     * @return one if newly parked, zero if this message identity is already parked
     */
    public int park(SequenceGapException.Gap gap, String topic, int partition, long offset, String key, byte[] raw) {
        return db.update(
                """
                INSERT INTO messaging.parked_message(message_id,body_hash,producer,aggregate_id,sequence,topic,partition_id,
                  offset_id,record_key,raw_body,trace_parent) VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING
                """,
                gap.messageId(),
                gap.hash(),
                gap.source(),
                gap.aggregate(),
                gap.sequence(),
                topic,
                partition,
                offset,
                key,
                raw,
                tracing.currentTraceparent());
    }

    /**
     * @param messageId a parked identity
     * @return its stored exact-byte fingerprint
     */
    public String parkedHash(UUID messageId) {
        return db.queryForObject(
                "SELECT body_hash FROM messaging.parked_message WHERE message_id=?", String.class, messageId);
    }

    /**
     * @param source scoped source stream
     * @param aggregate source aggregate
     * @return whether the stream already has a message waiting, so later messages must park behind it
     */
    public boolean streamParked(String source, UUID aggregate) {
        return Boolean.TRUE.equals(
                db.queryForObject(
                        "SELECT EXISTS(SELECT 1 FROM messaging.parked_message WHERE producer=? AND aggregate_id=? AND"
                                + " state='PARKED')",
                        Boolean.class,
                        source,
                        aggregate));
    }

    /**
     * @param limit most streams to return
     * @return streams whose lowest parked sequence is the next one to apply (or already applied), oldest first
     */
    public List<Stream> readyStreams(int limit) {
        return db.query(
                """
                SELECT p.producer,p.aggregate_id FROM messaging.parked_message p
                JOIN messaging.stream_position s ON s.producer=p.producer AND s.aggregate_id=p.aggregate_id
                WHERE p.state='PARKED'
                GROUP BY p.producer,p.aggregate_id,s.sequence HAVING min(p.sequence)<=s.sequence+1
                ORDER BY min(p.parked_at) LIMIT ?
                """,
                (r, n) -> new Stream(r.getString(1), r.getObject(2, UUID.class)),
                limit);
    }

    /**
     * Locks the stream's lowest parked message until the caller's transaction ends; another instance skips it.
     *
     * @param stream a stream returned by {@link #readyStreams}
     * @return its lowest parked message, if any is still parked and unlocked
     */
    public Optional<ParkedRecord> claimLowest(Stream stream) {
        return db.query(
                        """
                        SELECT message_id,sequence,topic,partition_id,offset_id,record_key,raw_body,trace_parent
                        FROM messaging.parked_message WHERE producer=? AND aggregate_id=? AND state='PARKED'
                        ORDER BY sequence,parked_at LIMIT 1 FOR UPDATE SKIP LOCKED
                        """,
                        (r, n) ->
                                new ParkedRecord(
                                        r.getObject(1, UUID.class),
                                        r.getLong(2),
                                        r.getString(3),
                                        r.getInt(4),
                                        r.getLong(5),
                                        r.getString(6),
                                        r.getBytes(7),
                                        r.getString(8)),
                        stream.source(),
                        stream.aggregate())
                .stream()
                .findFirst();
    }

    /**
     * @param messageId a claimed message applied, or found already applied, in this transaction
     */
    public void markApplied(UUID messageId) {
        resolve(messageId, "APPLIED", null);
    }

    /**
     * @param messageId a parked message that failed validation once its turn came; now held in quarantine
     * @param reason diagnostic limited to the column length
     */
    public void markQuarantined(UUID messageId, String reason) {
        resolve(messageId, "QUARANTINED", reason);
    }

    private void resolve(UUID messageId, String state, String error) {
        db.update(
                "UPDATE messaging.parked_message SET state=?,resolved_at=clock_timestamp(),last_error=? WHERE"
                        + " message_id=? AND state='PARKED'",
                state,
                error == null ? null : error.substring(0, Math.min(200, error.length())),
                messageId);
    }

    /**
     * @param messageId a parked message whose drain failed for an infrastructure reason; it stays parked
     * @param error diagnostic limited to the column length
     */
    public void recordError(UUID messageId, String error) {
        db.update(
                "UPDATE messaging.parked_message SET last_error=? WHERE message_id=? AND state='PARKED'",
                error.substring(0, Math.min(200, error.length())),
                messageId);
    }

    /**
     * Deletes parked rows resolved long ago; waiting rows are never candidates.
     *
     * @param retention minimum age since resolution
     * @param limit batch size
     * @return deleted rows
     */
    public int pruneResolved(Duration retention, int limit) {
        return db.update(
                """
                DELETE FROM messaging.parked_message p USING (
                  SELECT message_id FROM messaging.parked_message
                  WHERE resolved_at IS NOT NULL AND resolved_at<clock_timestamp()-make_interval(secs=>?)
                  ORDER BY resolved_at LIMIT ? FOR UPDATE SKIP LOCKED
                ) d WHERE p.message_id=d.message_id
                """,
                (double) retention.toSeconds(),
                limit);
    }

    /**
     * @return parked stream count, parked message count and oldest parked age in seconds
     */
    public Map<String, Object> diagnostics() {
        return db.queryForMap(
                """
                SELECT count(DISTINCT (producer,aggregate_id)) AS parked_streams, count(*) AS parked_messages,
                  COALESCE(EXTRACT(EPOCH FROM clock_timestamp()-min(parked_at)),0) AS oldest_parked_age_seconds
                FROM messaging.parked_message WHERE state='PARKED'
                """);
    }

    /**
     * One source stream.
     *
     * @param source scoped source stream
     * @param aggregate source aggregate
     */
    public record Stream(String source, UUID aggregate) {}

    /**
     * A parked Kafka record.
     *
     * @param messageId message identity
     * @param sequence stream sequence
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param key original Kafka key
     * @param raw original bytes
     * @param traceParent context of the span that parked it, or null
     */
    public record ParkedRecord(
            UUID messageId,
            long sequence,
            String topic,
            int partition,
            long offset,
            String key,
            byte[] raw,
            String traceParent) {
        /** A parked record without trace context. */
        public ParkedRecord(
                UUID messageId, long sequence, String topic, int partition, long offset, String key, byte[] raw) {
            this(messageId, sequence, topic, partition, offset, key, raw, null);
        }
    }
}
