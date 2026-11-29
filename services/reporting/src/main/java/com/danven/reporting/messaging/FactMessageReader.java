package com.danven.reporting.messaging;

import static com.danven.reporting.messaging.ReportingFactContracts.*;

import org.springframework.stereotype.Component;

import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * Parses and fully validates one fact record against its topic's v1 contract. Validation runs on the JSON tree, so
 * unknown, duplicate, missing and mistyped fields are rejected rather than ignored or coerced.
 */
@Component
public class FactMessageReader {
    static final Set<String> ENVELOPE =
            Set.of(
                    "messageId",
                    "operationId",
                    "type",
                    "schemaVersion",
                    "producer",
                    "aggregateType",
                    "aggregateId",
                    "sequence",
                    "correlationId",
                    "causationId",
                    "occurredAt",
                    "payload");
    static final Set<String> CHECKOUT =
            Set.of(
                    "checkoutId",
                    "occurrenceId",
                    "seatCount",
                    "amountMinor",
                    "currency",
                    "resolution",
                    "bookingId",
                    "confirmedAt",
                    "cancelledAt",
                    "createdAt");
    static final Set<String> PAYMENT =
            Set.of(
                    "paymentId",
                    "checkoutId",
                    "previousPaymentId",
                    "amountMinor",
                    "currency",
                    "status",
                    "paymentVersion",
                    "capturedMinor",
                    "refundedMinor",
                    "refundId");
    private static final Pattern UUID_TEXT =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");
    private final ObjectMapper json =
            JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    /**
     * @param topic source topic, which selects the contract
     * @param key Kafka key; must equal the aggregate ID
     * @param raw original record value
     * @return validated fact
     * @throws InvalidFactException malformed record, unsupported topic or any contract rule broken
     */
    public FactMessage read(String topic, String key, byte[] raw) {
        if (raw == null || raw.length == 0) {
            throw new InvalidFactException("Missing fact value");
        }
        JsonNode root;
        try {
            root = json.readTree(raw);
        } catch (RuntimeException e) {
            throw new InvalidFactException("Invalid fact JSON");
        }
        boolean checkout = CHECKOUT_TOPIC.equals(topic);
        if (!checkout && !PAYMENT_TOPIC.equals(topic)) {
            throw new InvalidFactException("Unsupported topic");
        }
        exactFields(root, ENVELOPE, "envelope");
        String type = checkout ? "CheckoutFact" : "PaymentFact";
        String producer = checkout ? "booking" : "payment";
        String aggregateType = checkout ? "checkout" : "payment";
        if (!type.equals(text(root, "type"))
                || !producer.equals(text(root, "producer"))
                || !aggregateType.equals(text(root, "aggregateType"))
                || integer(root, "schemaVersion") != 1) {
            throw new InvalidFactException("Unsupported fact type, producer or schema version");
        }
        UUID messageId = uuid(root, "messageId", false);
        if (!messageId.equals(uuid(root, "operationId", false))) {
            throw new InvalidFactException("Fact operationId must equal messageId");
        }
        UUID aggregate = uuid(root, "aggregateId", false);
        if (key == null || !aggregate.toString().equalsIgnoreCase(key)) {
            throw new InvalidFactException("Kafka key must equal aggregateId");
        }
        long sequence = integer(root, "sequence");
        if (sequence < 1) {
            throw new InvalidFactException("Invalid fact field: sequence");
        }
        uuid(root, "correlationId", false);
        uuid(root, "causationId", false);
        Instant occurredAt = instant(root, "occurredAt", false);
        JsonNode payload = root.get("payload");
        if (checkout) {
            var fact = checkoutFact(payload);
            if (!fact.checkoutId().equals(aggregate)) {
                throw new InvalidFactException("checkoutId must equal aggregateId");
            }
            return new CheckoutFactMessage(messageId, aggregate, sequence, occurredAt, fact);
        }
        var fact = paymentFact(payload);
        if (!fact.paymentId().equals(aggregate)) {
            throw new InvalidFactException("paymentId must equal aggregateId");
        }
        return new PaymentFactMessage(messageId, aggregate, sequence, occurredAt, fact);
    }

    private static CheckoutFact checkoutFact(JsonNode p) {
        exactFields(p, CHECKOUT, "payload");
        var fact =
                new CheckoutFact(
                        uuid(p, "checkoutId", false),
                        uuid(p, "occurrenceId", false),
                        (int) bounded(p, "seatCount", 1, 6),
                        bounded(p, "amountMinor", 0, Long.MAX_VALUE),
                        text(p, "currency"),
                        text(p, "resolution"),
                        uuid(p, "bookingId", true),
                        instant(p, "confirmedAt", true),
                        instant(p, "cancelledAt", true),
                        instant(p, "createdAt", false));
        if (!"SGD".equals(fact.currency())) {
            throw new InvalidFactException("Invalid fact field: currency");
        }
        if (!RESOLUTIONS.contains(fact.resolution())) {
            throw new InvalidFactException("Invalid fact field: resolution");
        }
        boolean booked = fact.resolution().equals("CONFIRMED") || fact.resolution().equals("CANCELLED");
        if (booked != (fact.bookingId() != null)) {
            throw new InvalidFactException("bookingId must be set exactly for CONFIRMED and CANCELLED");
        }
        if ((fact.bookingId() != null) != (fact.confirmedAt() != null)) {
            throw new InvalidFactException("confirmedAt must be set exactly when bookingId is set");
        }
        if (fact.resolution().equals("CANCELLED") != (fact.cancelledAt() != null)) {
            throw new InvalidFactException("cancelledAt must be set exactly for CANCELLED");
        }
        return fact;
    }

    private static PaymentFact paymentFact(JsonNode p) {
        exactFields(p, PAYMENT, "payload");
        var fact =
                new PaymentFact(
                        uuid(p, "paymentId", false),
                        uuid(p, "checkoutId", false),
                        uuid(p, "previousPaymentId", true),
                        bounded(p, "amountMinor", 0, Long.MAX_VALUE),
                        text(p, "currency"),
                        text(p, "status"),
                        bounded(p, "paymentVersion", 0, Long.MAX_VALUE),
                        bounded(p, "capturedMinor", 0, Long.MAX_VALUE),
                        bounded(p, "refundedMinor", 0, Long.MAX_VALUE),
                        uuid(p, "refundId", true));
        if (!"SGD".equals(fact.currency())) {
            throw new InvalidFactException("Invalid fact field: currency");
        }
        if (!STATUSES.contains(fact.status())) {
            throw new InvalidFactException("Invalid fact field: status");
        }
        if (fact.capturedMinor() != (CAPTURED.contains(fact.status()) ? fact.amountMinor() : 0)) {
            throw new InvalidFactException("capturedMinor must equal amountMinor exactly once captured");
        }
        if (fact.refundedMinor() != ("REFUNDED".equals(fact.status()) ? fact.amountMinor() : 0)) {
            throw new InvalidFactException("refundedMinor must equal amountMinor exactly when REFUNDED");
        }
        return fact;
    }

    private static void exactFields(JsonNode node, Set<String> expected, String where) {
        if (node == null || !node.isObject()) {
            throw new InvalidFactException("Fact " + where + " must be an object");
        }
        for (String name : node.propertyNames()) {
            if (!expected.contains(name)) {
                throw new InvalidFactException("Unknown fact field: " + where + "." + safe(name));
            }
        }
        for (String name : expected) {
            if (!node.has(name)) {
                throw new InvalidFactException("Missing fact field: " + where + "." + name);
            }
        }
    }

    private static String text(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (!value.isString()) {
            throw new InvalidFactException("Invalid fact field: " + name);
        }
        return value.stringValue();
    }

    private static long integer(JsonNode node, String name) {
        JsonNode value = node.get(name);
        if (!value.isIntegralNumber() || !value.canConvertToLong()) {
            throw new InvalidFactException("Invalid fact field: " + name);
        }
        return value.longValue();
    }

    private static long bounded(JsonNode node, String name, long min, long max) {
        long value = integer(node, name);
        if (value < min || value > max) {
            throw new InvalidFactException("Invalid fact field: " + name);
        }
        return value;
    }

    private static UUID uuid(JsonNode node, String name, boolean nullable) {
        JsonNode value = node.get(name);
        if (value.isNull() && nullable) {
            return null;
        }
        if (!value.isString() || !UUID_TEXT.matcher(value.stringValue()).matches()) {
            throw new InvalidFactException("Invalid fact field: " + name);
        }
        return UUID.fromString(value.stringValue());
    }

    private static Instant instant(JsonNode node, String name, boolean nullable) {
        JsonNode value = node.get(name);
        if (value.isNull() && nullable) {
            return null;
        }
        if (!value.isString()) {
            throw new InvalidFactException("Invalid fact field: " + name);
        }
        try {
            return OffsetDateTime.parse(value.stringValue(), DateTimeFormatter.ISO_OFFSET_DATE_TIME).toInstant();
        } catch (DateTimeParseException e) {
            throw new InvalidFactException("Invalid fact field: " + name);
        }
    }

    private static String safe(String name) {
        String printable = Objects.requireNonNullElse(name, "").replaceAll("[^A-Za-z0-9_]", "?");
        return printable.substring(0, Math.min(40, printable.length()));
    }
}
