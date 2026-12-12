package com.danven.messaging;

import org.springframework.jdbc.core.ConnectionCallback;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Array;
import java.time.Duration;
import java.util.*;

/**
 * Retention SQL over the calling service's own {@code messaging} schema. Each method is one bounded batch inside the
 * caller's transaction; rows are taken with {@code SKIP LOCKED}, so several instances can clean concurrently. Stream
 * positions and outgoing sequences are never deleted: they are what keeps an old sequence from applying again.
 */
public class MessagingMaintenanceRepository {
    private final JdbcTemplate db;

    /**
     * @param db service-owned datasource access; maintenance statements keep a five-second timeout
     */
    public MessagingMaintenanceRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * @param table unqualified table in the {@code messaging} schema
     * @return whether this service's schema has it (Reporting has no receipt table)
     */
    public boolean hasTable(String table) {
        return db.queryForObject("SELECT to_regclass(?) IS NOT NULL", Boolean.class, "messaging." + table);
    }

    /**
     * Deletes published outbox rows; unpublished and leased rows are never candidates, so relay order is unaffected.
     *
     * @param retention minimum age since publication
     * @param limit batch size
     * @return deleted rows
     */
    public int pruneOutbox(Duration retention, int limit) {
        return db.update(
                """
                DELETE FROM messaging.outbox o USING (
                  SELECT id FROM messaging.outbox
                  WHERE published_at IS NOT NULL AND published_at<clock_timestamp()-make_interval(secs=>?)
                  ORDER BY published_at LIMIT ? FOR UPDATE SKIP LOCKED
                ) d WHERE o.id=d.id
                """,
                (double) retention.toSeconds(),
                limit);
    }

    /**
     * Deletes receipts that carry their stream identity. Legacy receipts written before streams were recorded are kept
     * (a finite set), and a receipt is only deleted while its stream position exists to carry the watermark.
     *
     * @param retention minimum age since processing
     * @param limit batch size
     * @return highest deleted sequence per stream, for {@link #advanceWatermarks} in the same transaction
     */
    public List<PrunedStream> pruneReceipts(Duration retention, int limit) {
        return db.query(
                """
                WITH gone AS (
                  DELETE FROM messaging.receipt r USING (
                    SELECT message_id FROM messaging.receipt c
                    WHERE c.producer IS NOT NULL AND c.processed_at<clock_timestamp()-make_interval(secs=>?)
                      AND EXISTS(SELECT 1 FROM messaging.stream_position p
                                 WHERE p.producer=c.producer AND p.aggregate_id=c.aggregate_id)
                    ORDER BY c.processed_at LIMIT ? FOR UPDATE SKIP LOCKED
                  ) d WHERE r.message_id=d.message_id
                  RETURNING r.producer,r.aggregate_id,r.sequence
                )
                SELECT producer,aggregate_id,max(sequence),count(*) FROM gone
                GROUP BY producer,aggregate_id ORDER BY producer,aggregate_id
                """,
                (r, n) -> new PrunedStream(r.getString(1), r.getObject(2, UUID.class), r.getLong(3), r.getInt(4)),
                (double) retention.toSeconds(),
                limit);
    }

    /**
     * Raises each stream's pruned-through watermark. Must run in the transaction that deleted the receipts: a pruned
     * receipt without its watermark would make a late duplicate look like a conflicting message. Rows are locked in
     * key order, the same single-row lock {@code receive} takes, so concurrent cleanups cannot deadlock each other.
     *
     * @param streams sorted output of {@link #pruneReceipts}
     */
    public void advanceWatermarks(List<PrunedStream> streams) {
        if (streams.isEmpty()) {
            return;
        }
        db.execute(
                (ConnectionCallback<Void>)
                        connection -> {
                            Array producers =
                                    connection.createArrayOf(
                                            "text", streams.stream().map(PrunedStream::producer).toArray());
                            Array aggregates =
                                    connection.createArrayOf(
                                            "uuid", streams.stream().map(PrunedStream::aggregate).toArray());
                            Array sequences =
                                    connection.createArrayOf(
                                            "bigint", streams.stream().map(PrunedStream::through).toArray());
                            try (var statement =
                                    connection.prepareStatement(
                                            """
                                            WITH m AS (SELECT * FROM unnest(?::text[],?::uuid[],?::bigint[]) AS m(p,a,s)),
                                            locked AS (
                                              SELECT sp.producer,sp.aggregate_id FROM messaging.stream_position sp
                                              JOIN m ON sp.producer=m.p AND sp.aggregate_id=m.a
                                              ORDER BY sp.producer,sp.aggregate_id FOR UPDATE OF sp
                                            )
                                            UPDATE messaging.stream_position sp
                                            SET receipts_pruned_through=GREATEST(sp.receipts_pruned_through,m.s)
                                            FROM m JOIN locked l ON l.producer=m.p AND l.aggregate_id=m.a
                                            WHERE sp.producer=m.p AND sp.aggregate_id=m.a
                                            """)) {
                                statement.setQueryTimeout(5);
                                statement.setArray(1, producers);
                                statement.setArray(2, aggregates);
                                statement.setArray(3, sequences);
                                statement.executeUpdate();
                            }
                            return null;
                        });
    }

    /**
     * Deletes quarantine rows an operator resolved long ago; unresolved rows are never candidates.
     *
     * @param retention minimum age since resolution
     * @param limit batch size
     * @return deleted rows
     */
    public int pruneResolvedQuarantine(Duration retention, int limit) {
        return db.update(
                """
                DELETE FROM messaging.quarantine q USING (
                  SELECT topic,partition_id,offset_id FROM messaging.quarantine
                  WHERE resolved_at IS NOT NULL AND resolved_at<clock_timestamp()-make_interval(secs=>?)
                  ORDER BY resolved_at LIMIT ? FOR UPDATE SKIP LOCKED
                ) d WHERE q.topic=d.topic AND q.partition_id=d.partition_id AND q.offset_id=d.offset_id
                """,
                (double) retention.toSeconds(),
                limit);
    }

    /**
     * Locks the oldest requested replay until the caller's transaction ends; another instance skips it.
     *
     * @return the requested record, if any
     */
    public Optional<QuarantinedRecord> claimReplay() {
        return db.query(
                        """
                        SELECT topic,partition_id,offset_id,record_key,raw_body,trace_parent FROM messaging.quarantine
                        WHERE replay_requested_at IS NOT NULL AND resolved_at IS NULL
                        ORDER BY replay_requested_at,topic,partition_id,offset_id LIMIT 1 FOR UPDATE SKIP LOCKED
                        """,
                        (r, n) ->
                                new QuarantinedRecord(
                                        r.getString(1),
                                        r.getInt(2),
                                        r.getLong(3),
                                        r.getString(4),
                                        r.getBytes(5),
                                        r.getString(6)))
                .stream()
                .findFirst();
    }

    /**
     * @param record a claimed record whose replay just applied, or was an exact duplicate, in this transaction
     */
    public void markReplayed(QuarantinedRecord record) {
        db.update(
                "UPDATE messaging.quarantine SET resolved_at=clock_timestamp(),resolution='REPLAYED',"
                        + "resolution_note='Replayed from the stored bytes',replay_requested_at=NULL,replay_error=NULL"
                        + " WHERE topic=? AND partition_id=? AND offset_id=?",
                record.topic(),
                record.partition(),
                record.offset());
    }

    /**
     * Keeps a failed request but queues it behind the other requests.
     *
     * @param record the record whose replay just failed
     */
    public void postponeReplay(QuarantinedRecord record) {
        db.update(
                "UPDATE messaging.quarantine SET replay_requested_at=clock_timestamp() WHERE topic=? AND partition_id=?"
                        + " AND offset_id=? AND replay_requested_at IS NOT NULL AND resolved_at IS NULL",
                record.topic(),
                record.partition(),
                record.offset());
    }

    /**
     * Clears the request and records why the replay was refused; the row stays unresolved.
     *
     * @param record the claimed record
     * @param error reason, limited to the column length
     * @return one if the request was still pending
     */
    public int recordReplayError(QuarantinedRecord record, String error) {
        return db.update(
                "UPDATE messaging.quarantine SET replay_requested_at=NULL,replay_error=? WHERE topic=? AND"
                        + " partition_id=? AND offset_id=? AND replay_requested_at IS NOT NULL AND resolved_at IS NULL",
                error.substring(0, Math.min(200, error.length())),
                record.topic(),
                record.partition(),
                record.offset());
    }

    /**
     * A quarantined Kafka record, identified by its source coordinates.
     *
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param key original Kafka key, null for rows quarantined before keys were stored
     * @param raw original bytes
     * @param traceParent context of the span that quarantined it, or null
     */
    public record QuarantinedRecord(
            String topic, int partition, long offset, String key, byte[] raw, String traceParent) {
        /** A quarantined record without trace context. */
        public QuarantinedRecord(String topic, int partition, long offset, String key, byte[] raw) {
            this(topic, partition, offset, key, raw, null);
        }
    }

    /**
     * Highest pruned receipt sequence of one stream in one batch.
     *
     * @param producer scoped source stream
     * @param aggregate source aggregate
     * @param through highest deleted sequence
     * @param deleted receipts deleted for this stream
     */
    public record PrunedStream(String producer, UUID aggregate, long through, int deleted) {}
}
