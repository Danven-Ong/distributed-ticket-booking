package com.danven.messaging;

import com.danven.messaging.telemetry.MessageTracing;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Collection;
import java.util.Map;
import java.util.UUID;

/**
 * Hot-path messaging SQL over the calling service's own {@code messaging} schema: outbox, outgoing sequences, receipts,
 * stream positions and quarantine. Retention and repair SQL is in {@link MessagingMaintenanceRepository}. Callers own
 * transactions; this repository never commits or performs network calls.
 */
public class MessagingRepository {
    private final JdbcTemplate db;
    private final String[] deferredStreams;
    private final MessageTracing tracing;
    private volatile Boolean lostSequenceTable;

    /**
     * @param db service-owned datasource access; messaging statements keep a five-second timeout
     * @param deferredStreams stream types claimed only after every other eligible message, such as projection facts
     */
    public MessagingRepository(JdbcTemplate db, Collection<String> deferredStreams) {
        this(db, deferredStreams, MessageTracing.noop());
    }

    /**
     * @param db service-owned datasource access; messaging statements keep a five-second timeout
     * @param deferredStreams stream types claimed only after every other eligible message, such as projection facts
     * @param tracing source of the writing span's context, stored with each outbox and quarantine row
     */
    public MessagingRepository(JdbcTemplate db, Collection<String> deferredStreams, MessageTracing tracing) {
        this.tracing = tracing;
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
        this.deferredStreams = deferredStreams.toArray(String[]::new);
    }

    /**
     * Queues a message in a scoped stream inside the caller's business transaction.
     *
     * @param id stable outgoing message identity
     * @param stream stream type, such as occurrence, checkout or quarantine
     * @param aggregate routing identity
     * @param sequence contiguous positive sequence within the stream
     * @param topic destination topic
     * @param body serialized immutable message
     */
    public void enqueue(UUID id, String stream, UUID aggregate, long sequence, String topic, String body) {
        db.update(
                "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body,trace_parent)"
                        + " VALUES (?,?,?,?,?,?,?)",
                id,
                stream,
                aggregate,
                sequence,
                topic,
                body,
                tracing.currentTraceparent());
    }

    /**
     * @param stream stream type
     * @param aggregate stream identity
     * @return next contiguous sequence, allocated under a row lock held until the caller commits
     */
    public long nextSequence(String stream, UUID aggregate) {
        return db.queryForObject(
                """
                INSERT INTO messaging.outgoing_sequence(stream_type,aggregate_id,sequence) VALUES (?,?,1)
                ON CONFLICT(stream_type,aggregate_id) DO UPDATE SET sequence=messaging.outgoing_sequence.sequence+1
                RETURNING sequence
                """,
                Long.class,
                stream,
                aggregate);
    }

    /**
     * Deferred streams sort after coordination messages, so a fact backlog (such as a backfill) never delays workflow
     * commands or results. They are looked up separately, and only when nothing else is eligible: each lookup then walks
     * the pending index oldest first and stops at its first match, instead of reading the whole backlog for every claim.
     *
     * @param lease new fencing identity allocated by the caller
     * @return earliest eligible stream head with a 30-second lease, or null; caller owns the claim transaction
     */
    public OutboxDelivery claim(UUID lease) {
        var work = claim(lease, "<>ALL(?)");
        return work != null || deferredStreams.length == 0 ? work : claim(lease, "=ANY(?)");
    }

    private OutboxDelivery claim(UUID lease, String streams) {
        var rows =
                db.query(
                        """
                        WITH candidate AS (
                          SELECT o.id FROM messaging.outbox o
                          WHERE o.published_at IS NULL AND (o.lease_until IS NULL OR o.lease_until<clock_timestamp())
                            AND o.stream_type%s
                            AND NOT EXISTS(SELECT 1 FROM messaging.outbox p WHERE p.stream_type=o.stream_type AND p.aggregate_id=o.aggregate_id
                                           AND p.sequence<o.sequence AND p.published_at IS NULL)
                          ORDER BY o.created_at,o.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED
                        ) UPDATE messaging.outbox o SET lease_id=?,lease_until=clock_timestamp()+interval '30 seconds'
                        FROM candidate c WHERE o.id=c.id RETURNING o.id,o.aggregate_id,o.topic,o.body,o.trace_parent,
                          (extract(epoch FROM clock_timestamp()-o.created_at)*1000)::bigint
                        """
                                .formatted(streams),
                        (r, n) ->
                                new OutboxDelivery(
                                        r.getObject(1, UUID.class),
                                        r.getObject(2, UUID.class),
                                        r.getString(3),
                                        r.getString(4),
                                        lease,
                                        r.getString(5),
                                        r.getLong(6)),
                        deferredStreams,
                        lease);
        return rows.isEmpty() ? null : rows.getFirst();
    }

    /**
     * @param work original claim; a replaced lease cannot acknowledge delivery
     */
    public void published(OutboxDelivery work) {
        db.update(
                "UPDATE messaging.outbox SET published_at=clock_timestamp(),lease_id=NULL,lease_until=NULL WHERE id=?"
                        + " AND lease_id=?",
                work.id(),
                work.lease());
    }

    /**
     * @param work failed claim; preserve its message and defer the same lease for two seconds
     */
    public void failed(OutboxDelivery work) {
        db.update(
                "UPDATE messaging.outbox SET lease_until=clock_timestamp()+interval '2 seconds' WHERE id=? AND"
                        + " lease_id=?",
                work.id(),
                work.lease());
    }

    /**
     * @return pending outbox count, oldest pending age in seconds, retained quarantine count and unresolved quarantine
     *     count
     */
    public Map<String, Object> diagnostics() {
        return db.queryForMap(
                """
                SELECT count(*) FILTER (WHERE published_at IS NULL) AS pending_count,
                  COALESCE(EXTRACT(EPOCH FROM clock_timestamp()-min(created_at)
                    FILTER (WHERE published_at IS NULL)),0) AS oldest_age_seconds,
                  (SELECT count(*) FROM messaging.quarantine) AS quarantine_count,
                  (SELECT count(*) FROM messaging.quarantine WHERE resolved_at IS NULL) AS unresolved_quarantine_count
                FROM messaging.outbox
                """);
    }

    /**
     * @param id message identity
     * @param hash exact-byte fingerprint
     * @param source scoped source stream, recorded so cleanup can advance the stream's pruned-through watermark
     * @param aggregate source aggregate
     * @param sequence source sequence
     * @return one if newly claimed, zero for a duplicate (waits for a concurrent uncommitted claim)
     */
    public int insertReceipt(UUID id, String hash, String source, UUID aggregate, long sequence) {
        return db.update(
                "INSERT INTO messaging.receipt(message_id,body_hash,producer,aggregate_id,sequence) VALUES (?,?,?,?,?)"
                        + " ON CONFLICT DO NOTHING",
                id,
                hash,
                source,
                aggregate,
                sequence);
    }

    /**
     * @param source scoped source stream
     * @param aggregate source aggregate
     * @param sequence applied sequence
     * @param excluding the message being received, whose own receipt is already inserted
     * @return whether another message's receipt for this stream sequence is still retained
     */
    public boolean receiptExistsAt(String source, UUID aggregate, long sequence, UUID excluding) {
        return Boolean.TRUE.equals(
                db.queryForObject(
                        "SELECT EXISTS(SELECT 1 FROM messaging.receipt WHERE producer=? AND aggregate_id=? AND sequence=?"
                                + " AND message_id<>?)",
                        Boolean.class,
                        source,
                        aggregate,
                        sequence,
                        excluding));
    }

    /**
     * @param source scoped source stream
     * @param aggregate source aggregate
     * @param sequence an already passed sequence
     * @return whether an operator acknowledged this sequence as lost, so a copy arriving now must not be skipped as a
     *     duplicate; false on a schema without acknowledgements
     */
    public boolean acknowledgedLost(String source, UUID aggregate, long sequence) {
        Boolean table = lostSequenceTable;
        if (table == null) {
            table = db.queryForObject("SELECT to_regclass('messaging.lost_sequence') IS NOT NULL", Boolean.class);
            lostSequenceTable = table;
        }
        return table
                && Boolean.TRUE.equals(
                        db.queryForObject(
                                "SELECT EXISTS(SELECT 1 FROM messaging.lost_sequence WHERE producer=? AND aggregate_id=?"
                                        + " AND sequence=? AND acknowledged_at IS NOT NULL)",
                                Boolean.class,
                                source,
                                aggregate,
                                sequence));
    }

    /**
     * @param source scoped source stream, locked by the caller
     * @param aggregate source aggregate
     */
    public void recordExpiredDuplicate(String source, UUID aggregate) {
        db.update(
                "UPDATE messaging.stream_position SET expired_duplicate_count=expired_duplicate_count+1,"
                        + "last_expired_duplicate_at=clock_timestamp() WHERE producer=? AND aggregate_id=?",
                source,
                aggregate);
    }

    /**
     * @param id previously received identity
     * @return its stored exact-byte fingerprint
     */
    public String receiptHash(UUID id) {
        return db.queryForObject("SELECT body_hash FROM messaging.receipt WHERE message_id=?", String.class, id);
    }

    /**
     * @param source scoped source stream
     * @param aggregate source aggregate; creates its initial position if missing
     */
    public void initializeStream(String source, UUID aggregate) {
        db.update(
                "INSERT INTO messaging.stream_position(producer,aggregate_id) VALUES (?,?) ON CONFLICT DO NOTHING",
                source,
                aggregate);
    }

    /**
     * @param source scoped source stream
     * @param aggregate source aggregate
     * @return applied sequence, receipt watermark and legacy boundary, locked until the caller transaction ends
     */
    public StreamPosition lockStream(String source, UUID aggregate) {
        return db.queryForObject(
                "SELECT sequence,receipts_pruned_through,legacy_through FROM messaging.stream_position WHERE"
                        + " producer=? AND aggregate_id=? FOR UPDATE",
                (r, n) -> new StreamPosition(r.getLong(1), r.getLong(2), r.getLong(3)),
                source,
                aggregate);
    }

    /**
     * @param source scoped source stream
     * @param aggregate locked source aggregate
     * @param sequence successfully applied sequence
     */
    public void advanceStream(String source, UUID aggregate, long sequence) {
        db.update(
                "UPDATE messaging.stream_position SET sequence=? WHERE producer=? AND aggregate_id=?",
                sequence,
                source,
                aggregate);
    }

    /**
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param key original Kafka key, needed to replay the record; null if the record had none
     * @param raw original bytes, normalized by the caller if absent
     * @param reason diagnostic limited to the column length
     * @return one for a new quarantine record, zero if these source coordinates were already retained
     */
    public int insertQuarantine(String topic, int partition, long offset, String key, byte[] raw, String reason) {
        return db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason,trace_parent)"
                        + " VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                topic,
                partition,
                offset,
                key,
                raw,
                reason,
                tracing.currentTraceparent());
    }

    /**
     * Queues a message that may already exist, such as a quarantine diagnostic whose deterministic identity was used by
     * an earlier quarantine of the same coordinates.
     *
     * @param id stable outgoing message identity
     * @param stream stream type
     * @param aggregate routing identity
     * @param sequence contiguous positive sequence within the stream
     * @param topic destination topic
     * @param body serialized immutable message
     */
    public void enqueueOnce(UUID id, String stream, UUID aggregate, long sequence, String topic, String body) {
        db.update(
                "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body,trace_parent)"
                        + " VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                id,
                stream,
                aggregate,
                sequence,
                topic,
                body,
                tracing.currentTraceparent());
    }
}
