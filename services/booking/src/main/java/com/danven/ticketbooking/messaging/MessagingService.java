package com.danven.ticketbooking.messaging;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import com.danven.messaging.OutboxDelivery;
import com.danven.messaging.OutboxStore;

import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Validates messages and coordinates atomic receipt/effects/outbox work; SQL belongs to MessagingRepository. */
@Service
public class MessagingService implements OutboxStore {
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

    /** Saves an allocation message atomically with the caller's business changes. */
    public UUID workflow(
            String type,
            UUID operation,
            String stream,
            UUID aggregate,
            UUID correlation,
            UUID cause,
            long version,
            String hash,
            String outcome,
            String reason,
            Allocation allocation) {
        UUID id = UUID.randomUUID();
        Message message =
                new Message(
                        id,
                        operation,
                        type,
                        1,
                        "booking",
                        stream,
                        aggregate,
                        repository.nextSequence(stream, aggregate),
                        correlation,
                        cause,
                        allocation.decidedAt() == null ? allocation.requestedAt() : allocation.decidedAt(),
                        new Payload(version, hash, null, outcome, reason, allocation));
        repository.enqueueWorkflow(
                id, stream, aggregate, message.sequence(), "inventory.commands.v1", json.writeValueAsString(message));
        return id;
    }

    @Override
    public Map<String, Object> diagnostics() {
        return repository.diagnostics();
    }

    /**
     * @return one earliest-per-aggregate message under a 30-second expiring, fenced lease, or null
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
        receive(raw, key, expectedProducer, null, effect);
    }

    /**
     * Validates the topic contract before duplicate detection, then commits receipt/effect/outbox atomically.
     *
     * @param raw original bytes
     * @param key routing UUID
     * @param expectedProducer trusted producer for this service's incoming topics
     * @param topic source topic, or null for direct transaction tests
     * @param effect domain work in the same transaction
     * @throws Invalid unsupported topic, type, producer or envelope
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
        String source =
                "occurrence".equals(message.aggregateType())
                        ? message.producer()
                        : message.producer() + ":" + message.aggregateType();
        commit(raw, message.messageId(), source, message.aggregateId(), message.sequence(), () -> effect.accept(message));
    }

    /**
     * Queues a Payment command on its own checkout stream inside the caller's business transaction. Payment commands
     * use a sequence independent of Inventory commands for the same checkout, so neither consumer sees gaps.
     *
     * @param type RequestPayment, RequestRefund or GetPaymentOperationStatus
     * @param operation stable operation ID; RequestPayment/RequestRefund retries reuse it
     * @param correlation originating workflow, normally the checkout ID
     * @param occurredAt Booking database time
     * @param payload command body; its checkout ID routes the message
     * @return saved message identity
     */
    public UUID paymentCommand(
            String type,
            UUID operation,
            UUID correlation,
            java.time.Instant occurredAt,
            PaymentMessageContracts.Payload payload) {
        UUID id = UUID.randomUUID();
        UUID checkout = payload.checkoutId();
        long sequence = repository.nextSequence(PAYMENT_STREAM, checkout);
        var message =
                new PaymentMessageContracts.Message(
                        id, operation, type, 1, "booking", "checkout", checkout, sequence, correlation, id, occurredAt,
                        payload);
        repository.enqueueWorkflow(
                id,
                PAYMENT_STREAM,
                checkout,
                sequence,
                PaymentMessageContracts.COMMAND_TOPIC,
                json.writeValueAsString(message));
        return id;
    }

    /**
     * Validates a Payment result envelope and topic, then commits receipt, stream position and domain effects in one
     * transaction.
     *
     * @param raw original bytes
     * @param key checkout UUID routing key
     * @param topic source topic, or null for direct transaction tests
     * @param effect domain work in the same transaction
     * @throws Invalid malformed envelope, unsupported topic/type/producer, or reused identity
     * @throws Gap missing predecessor; retry without advancing the source offset
     */
    public void receivePayment(
            byte[] raw, String key, String topic, Consumer<PaymentMessageContracts.Message> effect) {
        PaymentMessageContracts.Message message;
        try {
            message = json.readValue(raw, PaymentMessageContracts.Message.class);
        } catch (RuntimeException e) {
            throw new Invalid("Invalid message JSON");
        }
        validatePaymentEnvelope(message, key);
        if (topic != null
                && (!PaymentMessageContracts.RESULT_TOPIC.equals(topic) || !PAYMENT_RESULTS.contains(message.type()))) {
            throw new Invalid("Message not allowed on source topic");
        }
        commit(
                raw,
                message.messageId(),
                "payment:checkout",
                message.aggregateId(),
                message.sequence(),
                () -> effect.accept(message));
    }

    /**
     * Stages the checkout's next fact version inside the caller's business transaction. The sequence is allocated
     * under its row lock before the state is read, so a later version always reflects every earlier committed change.
     *
     * @param checkout fact aggregate and Kafka key
     * @param occurredAt Booking database time
     * @param state reads the complete current checkout state after the sequence lock is held
     * @return staged message identity, derived from checkout and version
     */
    public UUID checkoutFact(
            UUID checkout, java.time.Instant occurredAt, Supplier<CheckoutFactContracts.CheckoutFact> state) {
        long sequence = repository.nextSequence(CheckoutFactContracts.STREAM, checkout);
        UUID id =
                UUID.nameUUIDFromBytes(
                        ("CheckoutFact:" + checkout + ":" + sequence).getBytes(StandardCharsets.UTF_8));
        var message =
                new CheckoutFactContracts.Message(
                        id,
                        id,
                        "CheckoutFact",
                        1,
                        "booking",
                        "checkout",
                        checkout,
                        sequence,
                        checkout,
                        id,
                        occurredAt,
                        state.get());
        repository.enqueueWorkflow(
                id,
                CheckoutFactContracts.STREAM,
                checkout,
                sequence,
                CheckoutFactContracts.TOPIC,
                json.writeValueAsString(message));
        return id;
    }

    static final String PAYMENT_STREAM = "payment-checkout";
    static final Set<String> PAYMENT_RESULTS =
            Set.of(
                    "PaymentAccepted",
                    "PaymentRejected",
                    "RefundAccepted",
                    "RefundRejected",
                    "PaymentStateChanged",
                    "PaymentOperationStatus");

    /**
     * @param m parsed Payment result
     * @param key Kafka routing key
     * @throws Invalid when any consumed envelope field is missing, wrong or misrouted
     */
    public static void validatePaymentEnvelope(PaymentMessageContracts.Message m, String key) {
        if (m == null
                || m.messageId() == null
                || m.operationId() == null
                || m.type() == null
                || m.schemaVersion() != 1
                || !"payment".equals(m.producer())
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

    private void commit(byte[] raw, UUID messageId, String source, UUID aggregate, long sequence, Runnable effect) {
        tx.executeWithoutResult(
                s -> {
                    String hash = java.util.HexFormat.of().formatHex(digest(raw));
                    int inserted = repository.insertReceipt(messageId, hash);
                    if (inserted == 0) {
                        String prior = repository.receiptHash(messageId);
                        if (!hash.equals(prior)) {
                            throw new Invalid("Message identity reused with different bytes");
                        }
                        return;
                    }
                    repository.initializeStream(source, aggregate);
                    long prior = repository.lockStream(source, aggregate);
                    if (sequence > prior + 1) {
                        throw new Gap();
                    }
                    if (sequence <= prior) {
                        throw new Invalid("Different message reuses an old stream sequence");
                    }
                    effect.run();
                    repository.advanceStream(source, aggregate, sequence);
                });
    }

    private void validateTopic(Message m, String topic) {
        boolean allowed =
                switch (topic) {
                    case "inventory.catalog-results.v1" ->
                            "inventory".equals(m.producer())
                                    && "CatalogInstallationResult".equals(m.type())
                                    && "occurrence".equals(m.aggregateType());
                    case "inventory.results.v1" ->
                            "inventory".equals(m.producer())
                                    && "InventoryOperationResult".equals(m.type())
                                    && Set.of("hold", "checkout").contains(m.aggregateType());
                    default -> false;
                };
        if (!allowed) {
            throw new Invalid("Message not allowed on source topic");
        }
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
                || m.aggregateType() == null
                || !Set.of("occurrence", "hold", "checkout").contains(m.aggregateType())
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
                || !m.payload().contentHash().matches("[a-f0-9]{64}")) {
            throw new Invalid("Unsupported or invalid envelope");
        }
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
