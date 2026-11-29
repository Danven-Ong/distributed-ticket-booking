package com.danven.reporting.messaging;

import static com.danven.reporting.messaging.ReportingFactContracts.*;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;
import tools.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;

/** Every consumed field of both v1 fact contracts: required, typed, bounded and cross-checked. */
class FactMessageReaderTest {
    static final ObjectMapper json = JsonMapper.builder().build();
    static final String CHECKOUT_KEY = "00000000-0000-0000-0000-000000000401";
    static final String PAYMENT_KEY = "00000000-0000-0000-0000-000000000701";
    final FactMessageReader reader = new FactMessageReader();

    static ObjectNode example(String name) {
        try {
            return (ObjectNode) json.readTree(Files.readAllBytes(Path.of("../../contracts/v1/" + name)));
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    static ObjectNode checkout() {
        return example("checkout-fact.example.json");
    }

    static ObjectNode payment() {
        return example("payment-fact.example.json");
    }

    static ObjectNode payload(ObjectNode message) {
        return (ObjectNode) message.get("payload");
    }

    FactMessage readCheckout(ObjectNode message) {
        return reader.read(CHECKOUT_TOPIC, CHECKOUT_KEY, json.writeValueAsBytes(message));
    }

    FactMessage readPayment(ObjectNode message) {
        return reader.read(PAYMENT_TOPIC, PAYMENT_KEY, json.writeValueAsBytes(message));
    }

    void rejectsCheckout(Consumer<ObjectNode> change) {
        var message = checkout();
        change.accept(message);
        assertThatThrownBy(() -> readCheckout(message)).isInstanceOf(InvalidFactException.class);
    }

    void rejectsPayment(Consumer<ObjectNode> change) {
        var message = payment();
        change.accept(message);
        assertThatThrownBy(() -> readPayment(message)).isInstanceOf(InvalidFactException.class);
    }

    @Test
    void publishedExamplesParseIntoTypedFacts() {
        var checkout = (CheckoutFactMessage) readCheckout(checkout());
        assertThat(checkout.source()).isEqualTo("booking");
        assertThat(checkout.sequence()).isEqualTo(2);
        assertThat(checkout.occurredAt()).isEqualTo(Instant.parse("2026-11-27T00:00:05Z"));
        assertThat(checkout.payload().resolution()).isEqualTo("CONFIRMED");
        assertThat(checkout.payload().seatCount()).isEqualTo(2);
        assertThat(checkout.payload().cancelledAt()).isNull();

        var payment = (PaymentFactMessage) readPayment(payment());
        assertThat(payment.source()).isEqualTo("payment");
        assertThat(payment.payload().checkoutId()).isEqualTo(UUID.fromString(CHECKOUT_KEY));
        assertThat(payment.payload().capturedMinor()).isEqualTo(12000);
        assertThat(payment.payload().previousPaymentId()).isNull();
    }

    @Test
    void backfillTimestampFormatAndLowercaseUuidsAreAccepted() {
        var message = checkout();
        payload(message).put("createdAt", "2026-11-27T00:00:00.000000Z");
        payload(message).put("confirmedAt", "2026-11-27T08:00:05.123456+08:00");
        var fact = (CheckoutFactMessage) readCheckout(message);
        assertThat(fact.payload().createdAt()).isEqualTo(Instant.parse("2026-11-27T00:00:00Z"));
        assertThat(fact.payload().confirmedAt()).isEqualTo(Instant.parse("2026-11-27T00:00:05.123456Z"));
    }

    static Stream<String> envelopeFields() {
        return FactMessageReader.ENVELOPE.stream();
    }

    @ParameterizedTest
    @MethodSource("envelopeFields")
    void everyEnvelopeFieldIsRequiredOnBothTopics(String field) {
        rejectsCheckout(m -> m.remove(field));
        rejectsPayment(m -> m.remove(field));
    }

    @ParameterizedTest
    @MethodSource("envelopeFields")
    void noEnvelopeFieldAcceptsNull(String field) {
        rejectsCheckout(m -> m.putNull(field));
        rejectsPayment(m -> m.putNull(field));
    }

    static Stream<String> checkoutFields() {
        return FactMessageReader.CHECKOUT.stream();
    }

    static Stream<String> paymentFields() {
        return FactMessageReader.PAYMENT.stream();
    }

    @ParameterizedTest
    @MethodSource("checkoutFields")
    void everyCheckoutPayloadFieldIsRequired(String field) {
        rejectsCheckout(m -> payload(m).remove(field));
    }

    @ParameterizedTest
    @MethodSource("paymentFields")
    void everyPaymentPayloadFieldIsRequired(String field) {
        rejectsPayment(m -> payload(m).remove(field));
    }

    @ParameterizedTest
    @ValueSource(strings = {"checkoutId", "occurrenceId", "seatCount", "amountMinor", "currency", "resolution", "createdAt"})
    void nonNullableCheckoutFieldsRejectNull(String field) {
        rejectsCheckout(m -> payload(m).putNull(field));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "paymentId",
                "checkoutId",
                "amountMinor",
                "currency",
                "status",
                "paymentVersion",
                "capturedMinor",
                "refundedMinor"
            })
    void nonNullablePaymentFieldsRejectNull(String field) {
        rejectsPayment(m -> payload(m).putNull(field));
    }

    @Test
    void nullablePaymentReferencesAcceptNullAndUuids() {
        var message = payment();
        payload(message).put("previousPaymentId", UUID.randomUUID().toString());
        payload(message).put("refundId", UUID.randomUUID().toString());
        assertThat(((PaymentFactMessage) readPayment(message)).payload().refundId()).isNotNull();
        rejectsPayment(m -> payload(m).put("refundId", "not-a-uuid"));
        rejectsPayment(m -> payload(m).put("previousPaymentId", 7));
    }

    @Test
    void unknownFieldsAreRejectedNotIgnored() {
        rejectsCheckout(m -> m.put("extra", 1));
        rejectsCheckout(m -> payload(m).put("extra", "x"));
        rejectsPayment(m -> m.put("traceparent", "x"));
        rejectsPayment(m -> payload(m).put("feeMinor", 0));
    }

    @Test
    void duplicateKeysAndMalformedBodiesAreRejected() {
        String body = new String(json.writeValueAsBytes(checkout()), StandardCharsets.UTF_8);
        byte[] duplicate = body.replaceFirst("\\{", "{\"sequence\":9,").getBytes(StandardCharsets.UTF_8);
        assertThatThrownBy(() -> reader.read(CHECKOUT_TOPIC, CHECKOUT_KEY, duplicate))
                .isInstanceOf(InvalidFactException.class);
        for (byte[] raw : new byte[][] {null, new byte[0], "{".getBytes(), "[]".getBytes(), "null".getBytes()}) {
            assertThatThrownBy(() -> reader.read(CHECKOUT_TOPIC, CHECKOUT_KEY, raw))
                    .isInstanceOf(InvalidFactException.class);
        }
    }

    @Test
    void topicSelectsContractAndProducer() {
        byte[] checkout = json.writeValueAsBytes(checkout());
        assertThatThrownBy(() -> reader.read(PAYMENT_TOPIC, CHECKOUT_KEY, checkout))
                .isInstanceOf(InvalidFactException.class);
        assertThatThrownBy(() -> reader.read("payment.results.v1", CHECKOUT_KEY, checkout))
                .isInstanceOf(InvalidFactException.class);
        rejectsCheckout(m -> m.put("type", "PaymentFact"));
        rejectsCheckout(m -> m.put("producer", "payment"));
        rejectsCheckout(m -> m.put("aggregateType", "payment"));
        rejectsCheckout(m -> m.put("schemaVersion", 2));
        rejectsCheckout(m -> m.put("schemaVersion", "1"));
        rejectsPayment(m -> m.put("producer", "booking"));
        rejectsPayment(m -> m.put("aggregateType", "checkout"));
    }

    @Test
    void identitiesMustAgree() {
        byte[] checkout = json.writeValueAsBytes(checkout());
        assertThatThrownBy(() -> reader.read(CHECKOUT_TOPIC, UUID.randomUUID().toString(), checkout))
                .isInstanceOf(InvalidFactException.class);
        assertThatThrownBy(() -> reader.read(CHECKOUT_TOPIC, null, checkout)).isInstanceOf(InvalidFactException.class);
        rejectsCheckout(m -> m.put("operationId", UUID.randomUUID().toString()));
        rejectsCheckout(m -> payload(m).put("checkoutId", UUID.randomUUID().toString()));
        rejectsPayment(m -> payload(m).put("paymentId", UUID.randomUUID().toString()));
        rejectsCheckout(m -> m.put("correlationId", "1-1-1-1-1"));
        rejectsCheckout(m -> m.put("causationId", 5));
    }

    @Test
    void numbersMustBeIntegersInRange() {
        rejectsCheckout(m -> m.put("sequence", 0));
        rejectsCheckout(m -> m.put("sequence", "2"));
        rejectsCheckout(m -> m.put("sequence", 2.5));
        rejectsCheckout(m -> payload(m).put("seatCount", 0));
        rejectsCheckout(m -> payload(m).put("seatCount", 7));
        rejectsCheckout(m -> payload(m).put("amountMinor", -1));
        rejectsCheckout(m -> payload(m).put("amountMinor", "12000"));
        rejectsPayment(m -> payload(m).put("paymentVersion", -1));
        rejectsPayment(m -> payload(m).put("amountMinor", 1e20));
    }

    @Test
    void timestampsNeedAnOffset() {
        rejectsCheckout(m -> m.put("occurredAt", "2026-11-27T00:00:05"));
        rejectsCheckout(m -> m.put("occurredAt", "yesterday"));
        rejectsCheckout(m -> payload(m).put("createdAt", 1764201600));
        rejectsCheckout(m -> payload(m).put("confirmedAt", "2026-13-27T00:00:05Z"));
    }

    @Test
    void checkoutResolutionRules() {
        rejectsCheckout(m -> payload(m).put("currency", "USD"));
        rejectsCheckout(m -> payload(m).put("resolution", "PAID"));
        rejectsCheckout(m -> payload(m).putNull("bookingId").putNull("confirmedAt"));
        rejectsCheckout(m -> payload(m).put("resolution", "OPEN"));
        rejectsCheckout(m -> payload(m).putNull("confirmedAt"));
        rejectsCheckout(m -> payload(m).put("resolution", "CANCELLED"));
        rejectsCheckout(m -> payload(m).put("cancelledAt", "2026-11-28T00:00:00Z"));
        var open = checkout();
        payload(open).put("resolution", "OPEN").putNull("bookingId").putNull("confirmedAt");
        assertThat(((CheckoutFactMessage) readCheckout(open)).payload().bookingId()).isNull();
        var cancelled = checkout();
        payload(cancelled).put("resolution", "CANCELLED").put("cancelledAt", "2026-11-28T00:00:00Z");
        assertThat(((CheckoutFactMessage) readCheckout(cancelled)).payload().cancelledAt()).isNotNull();
    }

    static Stream<Arguments> cashFlow() {
        return Stream.of(
                Arguments.of("PENDING", 0, 0, true),
                Arguments.of("DECLINED", 0, 0, true),
                Arguments.of("SUCCEEDED", 12000, 0, true),
                Arguments.of("REFUND_PENDING", 12000, 0, true),
                Arguments.of("REFUNDED", 12000, 12000, true),
                Arguments.of("SUCCEEDED", 0, 0, false),
                Arguments.of("PENDING", 12000, 0, false),
                Arguments.of("REFUNDED", 12000, 0, false),
                Arguments.of("REFUND_PENDING", 12000, 12000, false),
                Arguments.of("SETTLED", 12000, 0, false));
    }

    @ParameterizedTest
    @MethodSource("cashFlow")
    void capturedAndRefundedFollowStatus(String status, long captured, long refunded, boolean valid) {
        var message = payment();
        payload(message).put("status", status).put("capturedMinor", captured).put("refundedMinor", refunded);
        if (valid) {
            assertThat(((PaymentFactMessage) readPayment(message)).payload().status()).isEqualTo(status);
        } else {
            assertThatThrownBy(() -> readPayment(message)).isInstanceOf(InvalidFactException.class);
        }
    }

    @Test
    void paymentCurrencyIsSgd() {
        rejectsPayment(m -> payload(m).put("currency", "sgd"));
    }
}
