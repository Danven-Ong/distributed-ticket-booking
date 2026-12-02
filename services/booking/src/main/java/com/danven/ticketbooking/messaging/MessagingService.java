package com.danven.ticketbooking.messaging;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.OutboxService;

import org.springframework.stereotype.Service;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Service message contracts: validates envelopes and builds outgoing messages over the shared outbox/receipts. */
@Service
public class MessagingService {
    private final OutboxService outbox;
    private final MessageReceiptService receipts;
    private final ObjectMapper json;

    /**
     * @param outbox shared outbox over this service's messaging schema
     * @param receipts shared receipt, ordering and quarantine handling
     * @param json wire serializer
     */
    public MessagingService(OutboxService outbox, MessageReceiptService receipts, ObjectMapper json) {
        this.outbox = outbox;
        this.receipts = receipts;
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
        outbox.enqueue(
                message.messageId(),
                "occurrence",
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
                        outbox.nextSequence(stream, aggregate),
                        correlation,
                        cause,
                        allocation.decidedAt() == null ? allocation.requestedAt() : allocation.decidedAt(),
                        new Payload(version, hash, null, outcome, reason, allocation));
        outbox.enqueue(
                id, stream, aggregate, message.sequence(), "inventory.commands.v1", json.writeValueAsString(message));
        return id;
    }

    /**
     * Atomically commits receipt, stream position, local effects and outgoing messages.
     *
     * @param raw original bytes
     * @param key required occurrence UUID routing key
     * @param expectedProducer trusted topic writer
     * @param effect domain handler participating in this same database transaction
     * @throws Invalid malformed or conflicting contract
     * @throws com.danven.messaging.SequenceGapException missing predecessor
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
     * @throws com.danven.messaging.SequenceGapException missing predecessor; retry without advancing the offset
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
        receipts.receive(
                raw, message.messageId(), source, message.aggregateId(), message.sequence(), () -> effect.accept(message));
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
        long sequence = outbox.nextSequence(PAYMENT_STREAM, checkout);
        var message =
                new PaymentMessageContracts.Message(
                        id, operation, type, 1, "booking", "checkout", checkout, sequence, correlation, id, occurredAt,
                        payload);
        outbox.enqueue(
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
     * @throws com.danven.messaging.SequenceGapException missing predecessor; retry without advancing the offset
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
        receipts.receive(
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
        long sequence = outbox.nextSequence(CheckoutFactContracts.STREAM, checkout);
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
        outbox.enqueue(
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
     * @param key original Kafka key, kept so the record can be replayed
     * @param raw exact original bytes, or null for an absent Kafka value
     * @param reason failure diagnostic; persistence errors propagate for retry
     */
    public void quarantine(String topic, int partition, long offset, String key, byte[] raw, String reason) {
        receipts.quarantine(topic, partition, offset, key, raw, reason);
    }
}
