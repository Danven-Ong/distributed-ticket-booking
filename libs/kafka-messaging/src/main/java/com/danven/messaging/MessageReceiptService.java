package com.danven.messaging;

import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Map;
import java.util.UUID;

/**
 * Applies each received message exactly once per database: receipt, ordered stream position and the service's domain
 * effect commit in one transaction. Contract validation stays with the service, which runs it before calling here.
 */
public class MessageReceiptService {
    private final MessagingRepository repository;
    private final TransactionTemplate tx;
    private final ObjectMapper json;

    /**
     * @param repository messaging SQL over the service's own schema
     * @param tx transaction template whose manager owns the service datasource
     * @param json serializer for quarantine diagnostics
     */
    public MessageReceiptService(MessagingRepository repository, TransactionTemplate tx, ObjectMapper json) {
        this.repository = repository;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.json = json;
    }

    /**
     * Commits receipt, stream position and the effect atomically. An exact duplicate commits nothing and skips the
     * effect.
     *
     * @param raw original bytes, fingerprinted to detect identity reuse
     * @param messageId validated message identity
     * @param source scoped source stream, such as {@code payment:checkout}
     * @param aggregate source aggregate
     * @param sequence validated positive source sequence
     * @param effect domain work in the same transaction; its exceptions roll everything back
     * @throws InvalidMessageException identity reused with different bytes, or a different message at an applied
     *     sequence
     * @throws SequenceGapException missing predecessor; retry without advancing the source offset
     */
    public void receive(byte[] raw, UUID messageId, String source, UUID aggregate, long sequence, Runnable effect) {
        tx.executeWithoutResult(
                s -> {
                    String hash = HexFormat.of().formatHex(digest(raw));
                    if (repository.insertReceipt(messageId, hash) == 0) {
                        if (!hash.equals(repository.receiptHash(messageId))) {
                            throw new InvalidMessageException("Message identity reused with different bytes");
                        }
                        return;
                    }
                    repository.initializeStream(source, aggregate);
                    long prior = repository.lockStream(source, aggregate);
                    if (sequence > prior + 1) {
                        throw new SequenceGapException();
                    }
                    if (sequence <= prior) {
                        throw new InvalidMessageException("Different message reuses an old stream sequence");
                    }
                    effect.run();
                    repository.advanceStream(source, aggregate, sequence);
                });
    }

    /**
     * Saves poison bytes and a diagnostic outbox record together before the Kafka offset is acknowledged. Repeated
     * calls for the same source coordinates keep the first record and stage no second diagnostic.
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
                                                "schemaVersion", 1,
                                                "type", "MessageQuarantined",
                                                "messageId", id,
                                                "sourceTopic", topic,
                                                "partition", partition,
                                                "offset", offset,
                                                "reason", reason));
                        repository.enqueue(id, "quarantine", id, 1, "messaging.quarantine.v1", body);
                    }
                });
    }

    private static byte[] digest(byte[] raw) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(raw);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
