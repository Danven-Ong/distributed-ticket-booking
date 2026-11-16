package com.danven.ticketbooking.messaging;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Consumer;

/** Validates messages and coordinates atomic receipt/effects/outbox work; SQL belongs to MessagingRepository. */
@Service
public class MessagingService {
    private final MessagingRepository repository;
    private final TransactionTemplate tx;
    private final ObjectMapper json;

    public MessagingService(MessagingRepository repository, TransactionTemplate tx, ObjectMapper json) {
        this.repository = repository;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.json = json;
    }

    /**
     * Queues a message inside the caller's business transaction.
     *
     * @param message immutable outgoing message
     * @param topic destination topic
     * @return saved message identity
     */
    public UUID enqueue(Message message, String topic) {
        repository.enqueue(
                message.messageId(),
                message.aggregateId(),
                message.sequence(),
                topic,
                json.writeValueAsString(message));
        return message.messageId();
    }

    /**
     * @return one earliest-per-aggregate message under a 30-second expiring, fenced lease, or null
     */
    public OutboxDelivery claim() {
        return tx.execute(s -> repository.claim(UUID.randomUUID()));
    }

    /**
     * @param work original lease; obsolete workers cannot acknowledge replacement leases
     */
    public void published(OutboxDelivery work) {
        repository.published(work);
    }

    /**
     * @param work failed delivery; preserve its identity and defer publication
     */
    public void failed(OutboxDelivery work) {
        repository.failed(work);
    }

    /**
     * Atomically commits receipt, stream position, local effects and outgoing messages.
     *
     * @param raw original bytes
     * @param key required occurrence UUID routing key
     * @param expectedProducer trusted topic writer
     * @param effect domain handler participating in this same database transaction
     * @throws Invalid malformed or conflicting contract
     * @throws Gap missing predecessor
     */
    public void receive(byte[] raw, String key, String expectedProducer, Consumer<Message> effect) {
        Message message;
        try {
            message = json.readValue(raw, Message.class);
        } catch (RuntimeException e) {
            throw new Invalid("Invalid message JSON");
        }
        validate(message, key, expectedProducer);
        tx.executeWithoutResult(
                s -> {
                    String hash = java.util.HexFormat.of().formatHex(digest(raw));
                    int inserted = repository.insertReceipt(message.messageId(), hash);
                    if (inserted == 0) {
                        String prior = repository.receiptHash(message.messageId());
                        if (!hash.equals(prior)) throw new Invalid("Message identity reused with different bytes");
                        return;
                    }
                    repository.initializeStream(message.producer(), message.aggregateId());
                    long prior = repository.lockStream(message.producer(), message.aggregateId());
                    if (message.sequence() > prior + 1) throw new Gap();
                    if (message.sequence() <= prior)
                        throw new Invalid("Different message reuses an old stream sequence");
                    effect.accept(message);
                    repository.advanceStream(message.producer(), message.aggregateId(), message.sequence());
                });
    }

    private static byte[] digest(byte[] raw) {
        try {
            return java.security.MessageDigest.getInstance("SHA-256").digest(raw);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private void validate(Message m, String key, String producer) {
        if (m == null
                || m.messageId() == null
                || m.operationId() == null
                || m.schemaVersion() != 1
                || !producer.equals(m.producer())
                || !"occurrence".equals(m.aggregateType())
                || m.aggregateId() == null
                || !m.aggregateId().toString().equals(key)
                || m.sequence() < 1
                || m.correlationId() == null
                || m.causationId() == null
                || m.occurredAt() == null
                || m.payload() == null
                || m.type() == null
                || m.payload().catalogVersion() < 1
                || m.payload().contentHash() == null
                || !m.payload().contentHash().matches("[a-f0-9]{64}"))
            throw new Invalid("Unsupported or invalid envelope");
    }

    /**
     * Saves poison bytes and its diagnostic outbox record together before Kafka acknowledgement.
     *
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param raw exact original bytes, or null for an absent Kafka value
     * @param reason failure diagnostic; persistence errors propagate for retry
     */
    public void quarantine(String topic, int partition, long offset, byte[] raw, String reason) {
        tx.executeWithoutResult(
                s -> {
                    int saved =
                            repository.insertQuarantine(
                                    topic,
                                    partition,
                                    offset,
                                    raw == null ? new byte[0] : raw,
                                    reason.substring(0, Math.min(200, reason.length())));
                    if (saved == 1) {
                        UUID id =
                                UUID.nameUUIDFromBytes(
                                        (topic + ":" + partition + ":" + offset).getBytes(StandardCharsets.UTF_8));
                        String body =
                                json.writeValueAsString(
                                        Map.of(
                                                "schemaVersion",
                                                1,
                                                "type",
                                                "MessageQuarantined",
                                                "messageId",
                                                id,
                                                "sourceTopic",
                                                topic,
                                                "partition",
                                                partition,
                                                "offset",
                                                offset,
                                                "reason",
                                                reason));
                        repository.insertDiagnostic(id, body);
                    }
                });
    }
}
