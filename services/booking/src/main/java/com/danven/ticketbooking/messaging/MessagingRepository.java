package com.danven.ticketbooking.messaging;

import com.danven.messaging.OutboxDelivery;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.UUID;

/** Owned messaging SQL. Callers coordinate transactions; this repository never commits or performs network calls. */
@Repository
public class MessagingRepository {
    private final JdbcTemplate db;

    /**
     * @param db service-owned datasource access; messaging statements retain their five-second timeout
     */
    public MessagingRepository(JdbcTemplate db) {
        this.db = new JdbcTemplate(db.getDataSource());
        this.db.setQueryTimeout(5);
    }

    /**
     * @param id stable outgoing message identity
     * @param aggregate aggregate routing identity
     * @param sequence positive source sequence
     * @param topic destination topic
     * @param body serialized immutable message
     */
    public void enqueue(UUID id, UUID aggregate, long sequence, String topic, String body) {
        db.update(
                "INSERT INTO messaging.outbox(id,aggregate_id,sequence,topic,body) VALUES (?,?,?,?,?)",
                id,
                aggregate,
                sequence,
                topic,
                body);
    }

    /** Queues a scoped stream within the business transaction. */
    public void enqueueWorkflow(UUID id, String stream, UUID aggregate, long sequence, String topic, String body) {
        db.update(
                "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body) VALUES (?,?,?,?,?,?)",
                id,
                stream,
                aggregate,
                sequence,
                topic,
                body);
    }

    /** Allocates a contiguous sequence under a transaction-scoped row lock. */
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
     * Projection facts sort after coordination messages, so a fact backlog (such as the backfill) never delays
     * workflow commands or results.
     *
     * @param lease new fencing identity allocated by the service
     * @return earliest eligible message with a 30-second lease, or null; caller owns the claim transaction
     */
    public OutboxDelivery claim(UUID lease) {
        var rows =
                db.query(
                        """
                        WITH candidate AS (
                          SELECT o.id FROM messaging.outbox o
                          WHERE o.published_at IS NULL AND (o.lease_until IS NULL OR o.lease_until<clock_timestamp())
                            AND NOT EXISTS(SELECT 1 FROM messaging.outbox p WHERE p.stream_type=o.stream_type AND p.aggregate_id=o.aggregate_id
                                           AND p.sequence<o.sequence AND p.published_at IS NULL)
                          ORDER BY o.stream_type='checkout-facts',o.created_at,o.id LIMIT 1 FOR UPDATE OF o SKIP LOCKED
                        ) UPDATE messaging.outbox o SET lease_id=?,lease_until=clock_timestamp()+interval '30 seconds'
                        FROM candidate c WHERE o.id=c.id RETURNING o.id,o.aggregate_id,o.topic,o.body
                        """,
                        (r, n) ->
                                new OutboxDelivery(
                                        r.getObject(1, UUID.class),
                                        r.getObject(2, UUID.class),
                                        r.getString(3),
                                        r.getString(4),
                                        lease),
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
     * @return bounded diagnostic query: pending count, oldest pending age in seconds and retained quarantine count
     */
    public java.util.Map<String, Object> diagnostics() {
        return db.queryForMap(
                """
                SELECT count(*) FILTER (WHERE published_at IS NULL) AS pending_count,
                  COALESCE(EXTRACT(EPOCH FROM clock_timestamp()-min(created_at)
                    FILTER (WHERE published_at IS NULL)),0) AS oldest_age_seconds,
                  (SELECT count(*) FROM messaging.quarantine) AS quarantine_count
                FROM messaging.outbox
                """);
    }

    /**
     * @param id message identity
     * @param hash exact-byte fingerprint
     * @return one if newly claimed, zero for a duplicate
     */
    public int insertReceipt(UUID id, String hash) {
        return db.update(
                "INSERT INTO messaging.receipt(message_id,body_hash) VALUES (?,?) ON CONFLICT DO NOTHING", id, hash);
    }

    /**
     * @param id previously received identity
     * @return its stored exact-byte fingerprint
     */
    public String receiptHash(UUID id) {
        return db.queryForObject("SELECT body_hash FROM messaging.receipt WHERE message_id=?", String.class, id);
    }

    /**
     * @param producer expected source
     * @param aggregate source aggregate; creates its initial sequence if missing
     */
    public void initializeStream(String producer, UUID aggregate) {
        db.update(
                "INSERT INTO messaging.stream_position(producer,aggregate_id) VALUES (?,?) ON CONFLICT DO NOTHING",
                producer,
                aggregate);
    }

    /**
     * @param producer expected source
     * @param aggregate source aggregate
     * @return sequence locked until the caller transaction ends
     */
    public long lockStream(String producer, UUID aggregate) {
        return db.queryForObject(
                "SELECT sequence FROM messaging.stream_position WHERE producer=? AND aggregate_id=? FOR UPDATE",
                Long.class,
                producer,
                aggregate);
    }

    /**
     * @param producer expected source
     * @param aggregate locked source aggregate
     * @param sequence successfully applied sequence
     */
    public void advanceStream(String producer, UUID aggregate, long sequence) {
        db.update(
                "UPDATE messaging.stream_position SET sequence=? WHERE producer=? AND aggregate_id=?",
                sequence,
                producer,
                aggregate);
    }

    /**
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param raw original bytes, normalized by the service if absent
     * @param reason diagnostic limited to the database column length
     * @return one for a new quarantine record, zero if its source coordinates were already retained
     */
    public int insertQuarantine(String topic, int partition, long offset, byte[] raw, String reason) {
        return db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,raw_body,reason) VALUES (?,?,?,?,?) ON"
                    + " CONFLICT DO NOTHING",
                topic,
                partition,
                offset,
                raw,
                reason);
    }

    /**
     * @param id stable diagnostic identity
     * @param body diagnostic JSON, excluding poison bytes
     */
    public void insertDiagnostic(UUID id, String body) {
        db.update(
                "INSERT INTO messaging.outbox(id,aggregate_id,sequence,topic,body) VALUES"
                    + " (?,?,1,'messaging.quarantine.v1',?)",
                id,
                id,
                body);
    }
}
