package com.danven.payment;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import tools.jackson.databind.ObjectMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import java.util.stream.Stream;

/** Nested payload rules: every consumed field is required or must be absent for its command type. */
class PaymentMessageValidationTest {
    static final UUID CHECKOUT = UUID.randomUUID();
    static final Instant DEADLINE = Instant.parse("2026-11-27T00:05:00Z");
    static final Purchase PURCHASE = new Purchase(12000L, "SGD", DEADLINE, null);
    static final PaymentState STATE =
            new PaymentState(UUID.randomUUID(), CHECKOUT, null, 1, "SGD", DEADLINE, "PENDING", 0, false, null, null);
    final ObjectMapper json = new ObjectMapper();

    static Message message(String type, Payload payload) {
        UUID id = UUID.randomUUID();
        return new Message(id, id, type, 1, "booking", "checkout", CHECKOUT, 1, id, id, Instant.now(), payload);
    }

    static Payload payment(Purchase purchase) {
        return new Payload(CHECKOUT, purchase, null, null, null, null, null, null, null);
    }

    static Stream<Message> malformed() {
        UUID other = UUID.randomUUID();
        return Stream.of(
                // Routing binding.
                message("RequestPayment", new Payload(null, PURCHASE, null, null, null, null, null, null, null)),
                message("RequestPayment", new Payload(other, PURCHASE, null, null, null, null, null, null, null)),
                // Nested purchase terms.
                message("RequestPayment", payment(null)),
                message("RequestPayment", payment(new Purchase(null, "SGD", DEADLINE, null))),
                message("RequestPayment", payment(new Purchase(-1L, "SGD", DEADLINE, null))),
                message("RequestPayment", payment(new Purchase(1L, "USD", DEADLINE, null))),
                message("RequestPayment", payment(new Purchase(1L, null, DEADLINE, null))),
                message("RequestPayment", payment(new Purchase(1L, "SGD", null, null))),
                // Fields belonging to other command types.
                message("RequestPayment", new Payload(CHECKOUT, PURCHASE, other, null, null, null, null, null, null)),
                message("RequestPayment", new Payload(CHECKOUT, PURCHASE, null, other, null, null, null, null, null)),
                message("RequestRefund", new Payload(CHECKOUT, null, null, null, null, null, null, null, null)),
                message("RequestRefund", new Payload(CHECKOUT, PURCHASE, other, null, null, null, null, null, null)),
                message("RequestRefund", new Payload(CHECKOUT, null, other, other, null, null, null, null, null)),
                message("GetPaymentOperationStatus", new Payload(CHECKOUT, null, null, null, null, null, null, null, null)),
                message("GetPaymentOperationStatus", new Payload(CHECKOUT, PURCHASE, null, other, null, null, null, null, null)),
                message("GetPaymentOperationStatus", new Payload(CHECKOUT, null, other, other, null, null, null, null, null)),
                // Result-only fields are never accepted in a command.
                message("RequestPayment", new Payload(CHECKOUT, PURCHASE, null, null, "RequestPayment", null, null, null, null)),
                message("RequestPayment", new Payload(CHECKOUT, PURCHASE, null, null, null, "ACCEPTED", null, null, null)),
                message("RequestPayment", new Payload(CHECKOUT, PURCHASE, null, null, null, null, "X", null, null)),
                message("RequestPayment", new Payload(CHECKOUT, PURCHASE, null, null, null, null, null, STATE, null)),
                message("RequestPayment", new Payload(CHECKOUT, PURCHASE, null, null, null, null, null, null, Instant.now())),
                message("PaymentAccepted", payment(PURCHASE)));
    }

    @ParameterizedTest
    @MethodSource("malformed")
    void malformedPayloadIsInvalid(Message message) {
        assertThatThrownBy(() -> PaymentMessageHandler.validate(message)).isInstanceOf(Invalid.class);
    }

    @Test
    void optionalPredecessorAndMinimalCommandsAreValid() {
        UUID other = UUID.randomUUID();
        assertThatCode(() -> {
                    PaymentMessageHandler.validate(message("RequestPayment", payment(PURCHASE)));
                    PaymentMessageHandler.validate(
                            message("RequestPayment", payment(new Purchase(0L, "SGD", DEADLINE, other))));
                    PaymentMessageHandler.validate(message(
                            "RequestRefund", new Payload(CHECKOUT, null, other, null, null, null, null, null, null)));
                    PaymentMessageHandler.validate(message(
                            "GetPaymentOperationStatus",
                            new Payload(CHECKOUT, null, null, other, null, null, null, null, null)));
                })
                .doesNotThrowAnyException();
    }

    @Test
    void missingNestedNumberIsNotReadAsZero() {
        String body =
                """
                {"messageId":"%1$s","operationId":"%1$s","type":"RequestPayment","schemaVersion":1,
                 "producer":"booking","aggregateType":"checkout","aggregateId":"%2$s","sequence":1,
                 "correlationId":"%1$s","causationId":"%1$s","occurredAt":"2026-11-27T00:00:00Z",
                 "payload":{"checkoutId":"%2$s","purchase":{"currency":"SGD","holdDeadline":"2026-11-27T00:05:00Z"}}}
                """
                        .formatted(UUID.randomUUID(), CHECKOUT);
        var parsed = json.readValue(body, Message.class);
        assertThat(parsed.payload().purchase().amountMinor()).isNull();
        assertThatThrownBy(() -> PaymentMessageHandler.validate(parsed))
                .isInstanceOf(Invalid.class)
                .hasMessage("Invalid purchase binding");
    }

    @ParameterizedTest
    @ValueSource(strings = {"request-payment", "request-refund"})
    void commandFixturesParseAndPassValidation(String name) throws Exception {
        var message = json.readValue(fixture(name), Message.class);
        assertThat(message.producer()).isEqualTo("booking");
        assertThatCode(() -> PaymentMessageHandler.validate(message)).doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(strings = {"payment-accepted", "payment-state-changed", "payment-status-unknown"})
    void resultFixturesRoundTripWithoutLoss(String name) throws Exception {
        byte[] raw = fixture(name);
        var message = json.readValue(raw, Message.class);
        assertThat(message.producer()).isEqualTo("payment");
        assertThat(message.payload().outcome() != null || message.type().equals("PaymentStateChanged")).isTrue();
        assertThat(json.readTree(json.writeValueAsBytes(message))).isEqualTo(json.readTree(raw));
    }

    @Test
    void paymentFactFixtureRoundTripsAndMatchesLiveMapping() throws Exception {
        byte[] raw = fixture("payment-fact");
        var message = json.readValue(raw, com.danven.payment.messaging.PaymentFactContracts.Message.class);
        assertThat(json.readTree(json.writeValueAsBytes(message))).isEqualTo(json.readTree(raw));
        var f = message.payload();
        var view = new PaymentView(f.checkoutId(), f.paymentId(), f.previousPaymentId(), f.amountMinor(), f.currency(),
                Instant.parse("2026-11-27T00:05:00Z"), f.status(), f.paymentVersion(), false, f.refundId());
        assertThat(PaymentFactOutbox.fact(view)).isEqualTo(f);
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "PENDING,0,0", "DECLINED,0,0", "SUCCEEDED,700,0", "REFUND_PENDING,700,0", "REFUNDED,700,700"})
    void paymentFactCashFlowFollowsStatus(String status, long captured, long refunded) {
        var view = new PaymentView(UUID.randomUUID(), UUID.randomUUID(), null, 700, "SGD", Instant.EPOCH, status, 1,
                false, null);
        var fact = PaymentFactOutbox.fact(view);
        assertThat(fact.capturedMinor()).isEqualTo(captured);
        assertThat(fact.refundedMinor()).isEqualTo(refunded);
    }

    private static byte[] fixture(String name) throws Exception {
        return Files.readAllBytes(Path.of("../../contracts/v1", name + ".example.json"));
    }
}
