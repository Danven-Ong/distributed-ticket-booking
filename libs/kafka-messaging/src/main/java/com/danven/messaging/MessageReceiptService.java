package com.danven.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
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
    /**
     * Bound while an operator's replay runs. A live delivery skips a record whose original receipt expired so its
     * partition can continue; a replay refuses it, because skipping would be reported as applied.
     */
    static final ScopedValue<Boolean> REPLAYING = ScopedValue.newInstance();

    private static final Logger log = LoggerFactory.getLogger(MessageReceiptService.class);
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
     * effect. An old sequence whose receipt cleanup has already pruned (at or below the stream's pruned-through
     * watermark, with no other retained receipt at that sequence) cannot be compared any more: it is skipped and
     * counted on the stream as an expired duplicate, so a late re-send from a relay paused past its lease never
     * reapplies and is not mistaken for poison. A conflicting message at such a sequence is skipped the same way.
     * Sequences at or below the stream's legacy boundary keep receipts without a stream identity, which are never
     * pruned, so an unknown message there is always a conflict. A copy of a sequence an operator acknowledged as lost
     * is always a conflict too, whether or not receipt cleanup has passed it: it must stay visible, never be skipped.
     *
     * @param raw original bytes, fingerprinted to detect identity reuse
     * @param messageId validated message identity
     * @param source scoped source stream, such as {@code payment:checkout}
     * @param aggregate source aggregate
     * @param sequence validated positive source sequence
     * @param effect domain work in the same transaction; its exceptions roll everything back
     * @throws InvalidMessageException identity reused with different bytes, a different message at an applied
     *     sequence whose original receipt is still retained or predates stream identities, or a late copy of a
     *     sequence acknowledged lost
     * @throws SequenceGapException missing predecessor; retry without advancing the source offset
     */
    public void receive(byte[] raw, UUID messageId, String source, UUID aggregate, long sequence, Runnable effect) {
        tx.executeWithoutResult(
                s -> {
                    String hash = HexFormat.of().formatHex(digest(raw));
                    if (repository.insertReceipt(messageId, hash, source, aggregate, sequence) == 0) {
                        if (!hash.equals(repository.receiptHash(messageId))) {
                            throw new InvalidMessageException("Message identity reused with different bytes");
                        }
                        return;
                    }
                    repository.initializeStream(source, aggregate);
                    StreamPosition position = repository.lockStream(source, aggregate);
                    if (sequence > position.sequence() + 1) {
                        throw new SequenceGapException(
                                new SequenceGapException.Gap(
                                        messageId, hash, source, aggregate, sequence, position.sequence()));
                    }
                    if (sequence <= position.sequence()) {
                        if (repository.acknowledgedLost(source, aggregate, sequence)) {
                            throw new InvalidMessageException("Sequence was acknowledged lost");
                        }
                        if (position.mayHavePrunedReceipt(sequence)
                                && !repository.receiptExistsAt(source, aggregate, sequence, messageId)) {
                            if (REPLAYING.isBound()) {
                                throw new InvalidMessageException(
                                        "The original receipt has expired: a duplicate cannot be told from a conflict");
                            }
                            repository.recordExpiredDuplicate(source, aggregate);
                            log.warn(
                                    "Expired-receipt duplicate skipped messageId={} source={} aggregate={} sequence={}",
                                    messageId,
                                    source,
                                    aggregate,
                                    sequence);
                            return;
                        }
                        throw new InvalidMessageException("Different message reuses an old stream sequence");
                    }
                    effect.run();
                    repository.advanceStream(source, aggregate, sequence);
                });
    }

    /**
     * Saves poison bytes, their key and a diagnostic outbox record together before the Kafka offset is acknowledged.
     * Repeated calls for the same source coordinates keep the first record and stage no second diagnostic; coordinates
     * quarantined again after their resolved row was pruned reuse the earlier diagnostic identity harmlessly.
     *
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param key original Kafka key, kept so the record can be replayed
     * @param raw exact original bytes, or null for an absent Kafka value
     * @param reason failure diagnostic; persistence errors propagate for retry
     */
    public void quarantine(String topic, int partition, long offset, String key, byte[] raw, String reason) {
        tx.executeWithoutResult(
                s -> {
                    int saved =
                            repository.insertQuarantine(
                                    topic,
                                    partition,
                                    offset,
                                    key,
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
                        repository.enqueueOnce(id, "quarantine", id, 1, "messaging.quarantine.v1", body);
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
