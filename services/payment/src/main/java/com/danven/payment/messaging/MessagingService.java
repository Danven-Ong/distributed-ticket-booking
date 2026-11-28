package com.danven.payment.messaging;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import com.danven.messaging.OutboxDelivery;
import com.danven.messaging.OutboxStore;

import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

/** Validates envelopes and coordinates atomic receipt/effects/outbox work; SQL belongs to MessagingRepository. */
@Service
public class MessagingService implements OutboxStore {
    static final String COMMAND_STREAM = "booking:checkout";
    static final Set<String> COMMANDS = Set.of("RequestPayment", "RequestRefund", "GetPaymentOperationStatus");
    private final MessagingRepository repository;
    private final TransactionTemplate tx;
    private final ObjectMapper json;

    /**
     * @param repository owned messaging SQL
     * @param tx transaction template whose manager owns the Payment datasource
     * @param json wire serializer
     */
    public MessagingService(MessagingRepository repository, TransactionTemplate tx, ObjectMapper json) {
        this.repository = repository;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.json = json;
    }

    /**
     * Stages the payment's next fact version inside the caller's business transaction, on its own stream.
     *
     * @param occurredAt Payment database time
     * @param fact complete current attempt state; its payment ID is the aggregate and Kafka key
     * @return staged message identity, derived from payment and version
     */
    public UUID enqueueFact(Instant occurredAt, PaymentFactContracts.PaymentFact fact) {
        UUID payment = fact.paymentId();
        long sequence = repository.nextSequence(PaymentFactContracts.STREAM, payment);
        UUID id = UUID.nameUUIDFromBytes(("PaymentFact:" + payment + ":" + sequence).getBytes(StandardCharsets.UTF_8));
        var message =
                new PaymentFactContracts.Message(
                        id, id, "PaymentFact", 1, "payment", "payment", payment, sequence, fact.checkoutId(), id,
                        occurredAt, fact);
        repository.enqueue(
                id,
                PaymentFactContracts.STREAM,
                payment,
                sequence,
                PaymentFactContracts.TOPIC,
                json.writeValueAsString(message));
        return id;
    }

    /**
     * Queues a Payment result on the checkout stream inside the caller's business transaction.
     *
     * @param messageId stable identity; deterministic for state changes so one version is emitted once
     * @param type result type
     * @param operation operation this result answers or the payment whose state changed
     * @param correlation originating workflow
     * @param cause preceding message, or {@code messageId} for an unprompted state change
     * @param occurredAt Payment database decision time
     * @param payload result body; its checkout ID routes the message
     * @return queued message with its allocated sequence
     */
    public Message enqueueResult(
            UUID messageId,
            String type,
            UUID operation,
            UUID correlation,
            UUID cause,
            Instant occurredAt,
            Payload payload) {
        UUID checkout = payload.checkoutId();
        var message =
                new Message(
                        messageId,
                        operation,
                        type,
                        1,
                        "payment",
                        "checkout",
                        checkout,
                        repository.nextSequence("checkout", checkout),
                        correlation,
                        cause,
                        occurredAt,
                        payload);
        repository.enqueue(
                messageId, "checkout", checkout, message.sequence(), RESULT_TOPIC, json.writeValueAsString(message));
        return message;
    }

    @Override
    public Map<String, Object> diagnostics() {
        return repository.diagnostics();
    }

    /**
     * @return one earliest-per-stream message under a 30-second expiring, fenced lease, or null
     */
    @Override
    public OutboxDelivery claim() {
        return tx.execute(s -> repository.claim(UUID.randomUUID()));
    }

    /**
     * @param work original lease; obsolete workers cannot acknowledge replacement leases
     */
    @Override
    public void published(OutboxDelivery work) {
        repository.published(work);
    }

    /**
     * @param work failed delivery; preserve its identity and defer publication
     */
    @Override
    public void failed(OutboxDelivery work) {
        repository.failed(work);
    }

    /**
     * Validates the topic contract before duplicate detection, then commits receipt, stream position, domain
     * effects and outgoing results in one database transaction.
     *
     * @param raw original bytes
     * @param key checkout UUID routing key
     * @param expectedProducer trusted writer of this service's input topic
     * @param topic source topic, or null for direct transaction tests
     * @param effect domain work in the same transaction
     * @throws Invalid malformed envelope, unsupported topic/type/producer, or reused identity
     * @throws Gap missing predecessor; retry without advancing the source offset
     */
    public void receive(byte[] raw, String key, String expectedProducer, String topic, Consumer<Message> effect) {
        Message message;
        try {
            message = json.readValue(raw, Message.class);
        } catch (RuntimeException e) {
            throw new Invalid("Invalid message JSON");
        }
        validate(message, key, expectedProducer);
        if (topic != null) {
            validateTopic(message, topic);
        }
        tx.executeWithoutResult(
                s -> {
                    String hash = HexFormat.of().formatHex(digest(raw));
                    if (repository.insertReceipt(message.messageId(), hash) == 0) {
                        if (!hash.equals(repository.receiptHash(message.messageId()))) {
                            throw new Invalid("Message identity reused with different bytes");
                        }
                        return;
                    }
                    repository.initializeStream(COMMAND_STREAM, message.aggregateId());
                    long prior = repository.lockStream(COMMAND_STREAM, message.aggregateId());
                    if (message.sequence() > prior + 1) {
                        throw new Gap();
                    }
                    if (message.sequence() <= prior) {
                        throw new Invalid("Different message reuses an old stream sequence");
                    }
                    effect.accept(message);
                    repository.advanceStream(COMMAND_STREAM, message.aggregateId(), message.sequence());
                });
    }

    static void validateTopic(Message m, String topic) {
        boolean allowed =
                COMMAND_TOPIC.equals(topic)
                        && "booking".equals(m.producer())
                        && COMMANDS.contains(m.type())
                        && "checkout".equals(m.aggregateType());
        if (!allowed) {
            throw new Invalid(COMMAND_TOPIC.equals(topic) ? "Unsupported payment command" : "Unsupported topic");
        }
    }

    static void validate(Message m, String key, String producer) {
        if (m == null
                || m.messageId() == null
                || m.operationId() == null
                || m.type() == null
                || m.schemaVersion() != 1
                || !producer.equals(m.producer())
                || !"checkout".equals(m.aggregateType())
                || m.aggregateId() == null
                || !m.aggregateId().toString().equals(key)
                || m.sequence() < 1
                || m.correlationId() == null
                || m.causationId() == null
                || m.occurredAt() == null
                || m.payload() == null) {
            throw new Invalid("Unsupported or invalid envelope");
        }
    }

    private static byte[] digest(byte[] raw) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(raw);
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * Saves poison bytes and a diagnostic outbox record together before the Kafka offset is acknowledged.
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
                        repository.enqueue(id, "quarantine", id, 1, "messaging.quarantine.v1", body);
                    }
                });
    }
}
