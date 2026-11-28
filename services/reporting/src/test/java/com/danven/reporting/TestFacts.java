package com.danven.reporting;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/** Builds v1 fact bytes the way producers do: one deterministic message ID per aggregate and version. */
final class TestFacts {
    static final ObjectMapper json = JsonMapper.builder().build();

    private TestFacts() {}

    static UUID messageId(String type, UUID aggregate, long version) {
        return UUID.nameUUIDFromBytes((type + ":" + aggregate + ":" + version).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * @param resolution OPEN, CONFIRMED, REFUND_REQUIRED, EXPIRED or CANCELLED; booking fields follow the contract
     */
    static byte[] checkout(UUID checkout, UUID occurrence, long version, String resolution, long amount, int seats) {
        UUID id = messageId("CheckoutFact", checkout, version);
        boolean booked = resolution.equals("CONFIRMED") || resolution.equals("CANCELLED");
        var payload = new LinkedHashMap<String, Object>();
        payload.put("checkoutId", checkout);
        payload.put("occurrenceId", occurrence);
        payload.put("seatCount", seats);
        payload.put("amountMinor", amount);
        payload.put("currency", "SGD");
        payload.put("resolution", resolution);
        payload.put("bookingId", booked ? UUID.nameUUIDFromBytes(("booking:" + checkout).getBytes()) : null);
        payload.put("confirmedAt", booked ? "2026-11-29T00:00:05.000001Z" : null);
        payload.put("cancelledAt", resolution.equals("CANCELLED") ? "2026-11-29T00:10:00Z" : null);
        payload.put("createdAt", "2026-11-29T00:00:00.123456Z");
        return json.writeValueAsBytes(envelope(id, "CheckoutFact", "booking", "checkout", checkout, version, checkout, payload));
    }

    static byte[] checkout(UUID checkout, UUID occurrence, long version, String resolution) {
        return checkout(checkout, occurrence, version, resolution, 12000, 2);
    }

    /**
     * @param status PENDING, DECLINED, SUCCEEDED, REFUND_PENDING or REFUNDED; captured/refunded follow the contract
     */
    static byte[] payment(UUID payment, UUID checkout, long version, String status, long amount) {
        UUID id = messageId("PaymentFact", payment, version);
        boolean captured = status.equals("SUCCEEDED") || status.equals("REFUND_PENDING") || status.equals("REFUNDED");
        var payload = new LinkedHashMap<String, Object>();
        payload.put("paymentId", payment);
        payload.put("checkoutId", checkout);
        payload.put("previousPaymentId", null);
        payload.put("amountMinor", amount);
        payload.put("currency", "SGD");
        payload.put("status", status);
        payload.put("paymentVersion", version - 1);
        payload.put("capturedMinor", captured ? amount : 0);
        payload.put("refundedMinor", status.equals("REFUNDED") ? amount : 0);
        payload.put("refundId", status.startsWith("REFUND") ? UUID.nameUUIDFromBytes(("refund:" + payment).getBytes()) : null);
        return json.writeValueAsBytes(envelope(id, "PaymentFact", "payment", "payment", payment, version, checkout, payload));
    }

    private static Map<String, Object> envelope(
            UUID id,
            String type,
            String producer,
            String aggregateType,
            UUID aggregate,
            long version,
            UUID correlation,
            Map<String, Object> payload) {
        var m = new LinkedHashMap<String, Object>();
        m.put("messageId", id);
        m.put("operationId", id);
        m.put("type", type);
        m.put("schemaVersion", 1);
        m.put("producer", producer);
        m.put("aggregateType", aggregateType);
        m.put("aggregateId", aggregate);
        m.put("sequence", version);
        m.put("correlationId", correlation);
        m.put("causationId", id);
        m.put("occurredAt", "2026-11-29T00:00:0" + Math.min(version, 9) + "Z");
        m.put("payload", payload);
        return m;
    }
}
