package com.danven.ticketbooking.booking;

import static com.danven.ticketbooking.messaging.PaymentMessageContracts.*;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.danven.ticketbooking.messaging.MessageContracts.Invalid;
import com.danven.ticketbooking.messaging.MessagingService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;

/** Every consumed Payment result field is required or must be absent; failures quarantine, never retry. */
class PaymentWorkflowServiceValidationTest {
    static final UUID CHECKOUT = UUID.randomUUID(), PAYMENT = UUID.randomUUID(), OTHER = UUID.randomUUID();
    static final Instant NOW = Instant.parse("2026-11-28T00:00:00Z"), DEADLINE = NOW.plusSeconds(300);
    final ObjectMapper json = new ObjectMapper();

    static PaymentState state(
            UUID payment, UUID checkout, Long amount, String currency, Instant deadline, String status, Long version,
            Boolean attention) {
        return new PaymentState(payment, checkout, null, amount, currency, deadline, status, version, attention, null,
                null);
    }

    static final PaymentState VALID = state(PAYMENT, CHECKOUT, 100L, "SGD", DEADLINE, "PENDING", 0L, false);

    static Message message(String type, Payload payload) {
        UUID id = UUID.randomUUID();
        return new Message(id, id, type, 1, "payment", "checkout", CHECKOUT, 1, id, id, NOW, payload);
    }

    static Payload accepted(PaymentState state) {
        return new Payload(CHECKOUT, null, PAYMENT, null, null, "ACCEPTED", null, state, NOW);
    }

    static Payload status(String outcome, String reason, String kind, PaymentState state) {
        return new Payload(CHECKOUT, null, state == null ? null : PAYMENT, OTHER, kind, outcome, reason, state, NOW);
    }

    static Stream<Message> malformed() {
        return Stream.of(
                // Routing and decision time.
                message("PaymentAccepted", new Payload(null, null, PAYMENT, null, null, "ACCEPTED", null, VALID, NOW)),
                message("PaymentAccepted", new Payload(OTHER, null, PAYMENT, null, null, "ACCEPTED", null, VALID, NOW)),
                message("PaymentAccepted", new Payload(CHECKOUT, null, PAYMENT, null, null, "ACCEPTED", null, VALID, null)),
                // Outcome per type.
                message("PaymentAccepted", new Payload(CHECKOUT, null, PAYMENT, null, null, "REJECTED", null, VALID, NOW)),
                message("RefundAccepted", new Payload(CHECKOUT, null, PAYMENT, null, null, "ACCEPTED", "X", VALID, NOW)),
                message("PaymentRejected", new Payload(CHECKOUT, null, null, null, null, "REJECTED", null, null, NOW)),
                message("RefundRejected", new Payload(CHECKOUT, null, null, null, null, "REJECTED", " ", null, NOW)),
                message("PaymentRejected", new Payload(CHECKOUT, null, null, null, null, "ACCEPTED", "X", null, NOW)),
                message("PaymentStateChanged", new Payload(CHECKOUT, null, PAYMENT, null, null, "ACCEPTED", null, VALID, NOW)),
                message("PaymentStateChanged", new Payload(CHECKOUT, null, PAYMENT, null, null, null, "X", VALID, NOW)),
                // Status answers.
                message("PaymentOperationStatus", new Payload(CHECKOUT, null, null, null, null, "UNKNOWN", "X", null, NOW)),
                message("PaymentOperationStatus", status(null, null, null, null)),
                message("PaymentOperationStatus", status("MAYBE", "X", null, null)),
                message("PaymentOperationStatus", status("UNKNOWN", null, null, null)),
                message("PaymentOperationStatus", status("REJECTED", "X", null, null)),
                message("PaymentOperationStatus", status("ACCEPTED", null, "Other", VALID)),
                message("PaymentOperationStatus", status("ACCEPTED", null, "RequestPayment", null)),
                // Nested snapshot fields.
                message("PaymentAccepted", accepted(null)),
                message("PaymentAccepted", new Payload(CHECKOUT, null, OTHER, null, null, "ACCEPTED", null, VALID, NOW)),
                message("PaymentAccepted", accepted(state(null, CHECKOUT, 100L, "SGD", DEADLINE, "PENDING", 0L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, OTHER, 100L, "SGD", DEADLINE, "PENDING", 0L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, null, "SGD", DEADLINE, "PENDING", 0L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, -1L, "SGD", DEADLINE, "PENDING", 0L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, 100L, "USD", DEADLINE, "PENDING", 0L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, 100L, "SGD", null, "PENDING", 0L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, 100L, "SGD", DEADLINE, "PAID", 0L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, 100L, "SGD", DEADLINE, "PENDING", null, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, 100L, "SGD", DEADLINE, "PENDING", -1L, false))),
                message("PaymentAccepted", accepted(state(PAYMENT, CHECKOUT, 100L, "SGD", DEADLINE, "PENDING", 0L, null))),
                message("PaymentStateChanged", new Payload(CHECKOUT, null, PAYMENT, null, null, null, null, null, NOW)),
                // Not a result type.
                message("RequestPayment", accepted(VALID)));
    }

    @ParameterizedTest
    @MethodSource("malformed")
    void malformedResultIsInvalid(Message message) {
        assertThatThrownBy(() -> PaymentWorkflowService.validate(message)).isInstanceOf(Invalid.class);
    }

    @Test
    void wellFormedResultsAreValid() {
        assertThatCode(() -> {
                    PaymentWorkflowService.validate(message("PaymentAccepted", accepted(VALID)));
                    PaymentWorkflowService.validate(message("RefundAccepted", accepted(VALID)));
                    PaymentWorkflowService.validate(message(
                            "PaymentRejected",
                            new Payload(CHECKOUT, null, null, null, null, "REJECTED", "DEADLINE_EXPIRED", null, NOW)));
                    PaymentWorkflowService.validate(message(
                            "PaymentStateChanged",
                            new Payload(CHECKOUT, null, PAYMENT, null, null, null, null, VALID, NOW)));
                    PaymentWorkflowService.validate(
                            message("PaymentOperationStatus", status("UNKNOWN", "OPERATION_UNKNOWN", null, null)));
                    PaymentWorkflowService.validate(
                            message("PaymentOperationStatus", status("REJECTED", "X", "RequestRefund", null)));
                    PaymentWorkflowService.validate(
                            message("PaymentOperationStatus", status("ACCEPTED", null, "RequestPayment", VALID)));
                })
                .doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"payment-accepted", "payment-state-changed", "payment-status-unknown"})
    void sharedResultFixturesPassBookingValidation(String name) throws Exception {
        var message = json.readValue(
                Files.readAllBytes(Path.of("../../contracts/v1", name + ".example.json")), Message.class);
        assertThatCode(() -> {
                    MessagingService.validatePaymentEnvelope(message, message.aggregateId().toString());
                    PaymentWorkflowService.validate(message);
                })
                .doesNotThrowAnyException();
    }

    @Test
    void envelopeRulesRejectWrongProducerTypeAndRoutingBeforeDatabaseWork() {
        var messages = new MessagingService(mock(com.danven.ticketbooking.messaging.MessagingRepository.class),
                mock(TransactionTemplate.class), json);
        var wrongProducer = new Message(UUID.randomUUID(), UUID.randomUUID(), "PaymentAccepted", 1, "booking",
                "checkout", CHECKOUT, 1, CHECKOUT, CHECKOUT, NOW, accepted(VALID));
        var unknownType = new Message(UUID.randomUUID(), UUID.randomUUID(), "RequestPayment", 1, "payment",
                "checkout", CHECKOUT, 1, CHECKOUT, CHECKOUT, NOW, accepted(VALID));
        var noSequence = new Message(UUID.randomUUID(), UUID.randomUUID(), "PaymentAccepted", 1, "payment",
                "checkout", CHECKOUT, 0, CHECKOUT, CHECKOUT, NOW, accepted(VALID));
        for (var bad : java.util.List.of(wrongProducer, noSequence)) {
            assertThatThrownBy(() -> messages.receivePayment(
                            json.writeValueAsBytes(bad), CHECKOUT.toString(), RESULT_TOPIC, m -> fail("no effect")))
                    .isInstanceOf(Invalid.class);
        }
        assertThatThrownBy(() -> messages.receivePayment(
                        json.writeValueAsBytes(unknownType), CHECKOUT.toString(), RESULT_TOPIC, m -> fail("no effect")))
                .isInstanceOf(Invalid.class)
                .hasMessage("Message not allowed on source topic");
        assertThatThrownBy(() -> messages.receivePayment(
                        json.writeValueAsBytes(message("PaymentAccepted", accepted(VALID))),
                        OTHER.toString(),
                        RESULT_TOPIC,
                        m -> fail("no effect")))
                .isInstanceOf(Invalid.class);
        assertThatThrownBy(() -> messages.receivePayment("{".getBytes(), CHECKOUT.toString(), RESULT_TOPIC, m -> {}))
                .isInstanceOf(Invalid.class)
                .hasMessage("Invalid message JSON");
    }
}
