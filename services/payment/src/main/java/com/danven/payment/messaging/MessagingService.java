package com.danven.payment.messaging;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.OutboxService;

import org.springframework.stereotype.Service;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;

/** Payment's message contracts: validates envelopes and builds outgoing messages over the shared outbox/receipts. */
@Service
public class MessagingService {
    static final String COMMAND_STREAM = "booking:checkout";
    static final Set<String> COMMANDS = Set.of("RequestPayment", "RequestRefund", "GetPaymentOperationStatus");
    private final OutboxService outbox;
    private final MessageReceiptService receipts;
    private final ObjectMapper json;

    /**
     * @param outbox shared outbox over Payment's messaging schema
     * @param receipts shared receipt, ordering and quarantine handling
     * @param json wire serializer
     */
    public MessagingService(OutboxService outbox, MessageReceiptService receipts, ObjectMapper json) {
        this.outbox = outbox;
        this.receipts = receipts;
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
        long sequence = outbox.nextSequence(PaymentFactContracts.STREAM, payment);
        UUID id = UUID.nameUUIDFromBytes(("PaymentFact:" + payment + ":" + sequence).getBytes(StandardCharsets.UTF_8));
        var message =
                new PaymentFactContracts.Message(
                        id, id, "PaymentFact", 1, "payment", "payment", payment, sequence, fact.checkoutId(), id,
                        occurredAt, fact);
        outbox.enqueue(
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
                        outbox.nextSequence("checkout", checkout),
                        correlation,
                        cause,
                        occurredAt,
                        payload);
        outbox.enqueue(
                messageId, "checkout", checkout, message.sequence(), RESULT_TOPIC, json.writeValueAsString(message));
        return message;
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
     * @throws Invalid malformed envelope or unsupported topic/type/producer
     * @throws com.danven.messaging.InvalidMessageException reused identity or sequence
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
        receipts.receive(
                raw,
                message.messageId(),
                COMMAND_STREAM,
                message.aggregateId(),
                message.sequence(),
                () -> effect.accept(message));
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

    /**
     * Saves poison bytes and a diagnostic outbox record together before the Kafka offset is acknowledged.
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
