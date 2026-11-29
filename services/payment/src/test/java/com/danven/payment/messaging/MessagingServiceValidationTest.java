package com.danven.payment.messaging;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.OutboxService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/** Every consumed envelope field is required; failures are Invalid (quarantine) before any database work. */
class MessagingServiceValidationTest {
    static final UUID CHECKOUT = UUID.randomUUID();
    final OutboxService outbox = mock(OutboxService.class);
    final MessageReceiptService receipts = mock(MessageReceiptService.class);
    final ObjectMapper json = new ObjectMapper();
    final MessagingService messages = new MessagingService(outbox, receipts, json);

    static Message valid() {
        UUID id = UUID.randomUUID();
        return new Message(
                id,
                UUID.randomUUID(),
                "GetPaymentOperationStatus",
                1,
                "booking",
                "checkout",
                CHECKOUT,
                1,
                id,
                id,
                Instant.parse("2026-11-27T00:00:00Z"),
                new Payload(CHECKOUT, null, null, UUID.randomUUID(), null, null, null, null, null));
    }

    static Message with(UnaryOperator<Message> change) {
        return change.apply(valid());
    }

    static Stream<Message> malformedEnvelopes() {
        return Stream.of(
                with(m -> new Message(null, m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), null, m.type(), 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), null, 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 2, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, "payment", m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, null, m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), null,
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), "hold",
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        null, 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        UUID.randomUUID(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 0, m.correlationId(), m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, null, m.causationId(), m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), null, m.occurredAt(), m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), null, m.payload())),
                with(m -> new Message(m.messageId(), m.operationId(), m.type(), 1, m.producer(), m.aggregateType(),
                        m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), null)));
    }

    @ParameterizedTest
    @MethodSource("malformedEnvelopes")
    void malformedEnvelopeIsInvalidBeforeDatabaseWork(Message message) {
        assertThatThrownBy(() -> receive(json.writeValueAsBytes(message), COMMAND_TOPIC))
                .isInstanceOf(Invalid.class)
                .hasMessageContaining("envelope");
        verifyNoInteractions(outbox, receipts);
    }

    @Test
    void unparseableBytesAndAbsentValueAreInvalidJson() {
        assertThatThrownBy(() -> receive("{not json".getBytes(), COMMAND_TOPIC))
                .isInstanceOf(Invalid.class)
                .hasMessage("Invalid message JSON");
        assertThatThrownBy(() -> receive(null, COMMAND_TOPIC)).isInstanceOf(Invalid.class);
        verifyNoInteractions(outbox, receipts);
    }

    @Test
    void nonCommandTypeAndForeignTopicAreRejected() {
        var result = with(m -> new Message(m.messageId(), m.operationId(), "PaymentAccepted", 1, "booking",
                "checkout", m.aggregateId(), 1, m.correlationId(), m.causationId(), m.occurredAt(), m.payload()));
        assertThatThrownBy(() -> receive(json.writeValueAsBytes(result), COMMAND_TOPIC))
                .isInstanceOf(Invalid.class)
                .hasMessage("Unsupported payment command");
        assertThatThrownBy(() -> receive(json.writeValueAsBytes(valid()), RESULT_TOPIC))
                .isInstanceOf(Invalid.class)
                .hasMessage("Unsupported topic");
        verifyNoInteractions(outbox, receipts);
    }

    @Test
    void validEnvelopePassesEnvelopeAndTopicRules() {
        assertThatCode(() -> {
                    MessagingService.validate(valid(), CHECKOUT.toString(), "booking");
                    MessagingService.validateTopic(valid(), COMMAND_TOPIC);
                })
                .doesNotThrowAnyException();
    }

    private void receive(byte[] raw, String topic) {
        messages.receive(raw, CHECKOUT.toString(), "booking", topic, m -> {
            throw new AssertionError("effect must not run");
        });
    }
}
