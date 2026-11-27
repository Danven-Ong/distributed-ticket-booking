package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.*;

/** Booking-owned purchase terms plus an explicitly observed, potentially stale financial summary. */
public record CheckoutResponse(
        UUID id,
        UUID holdId,
        long amountMinor,
        String currency,
        Instant deadline,
        String status,
        UUID bookingId,
        PaymentRequest paymentRequest,
        List<Price> seats,
        InventoryOperation inventoryOperation) {
    /** Durable Inventory coordination, separate from the financial observation. */
    public record InventoryOperation(UUID id, String kind, String status, String reason) {}

    /** id is the booking command, paymentId belongs to payment and is unknown until handoff resolves. */
    public record PaymentRequest(
            UUID id,
            UUID previousPaymentId,
            UUID paymentId,
            String phase,
            String paymentStatus,
            long paymentVersion,
            Instant observedAt,
            boolean actionRequired,
            UUID refundId) {}

    /** Price captured once, in SGD minor units. */
    public record Price(UUID seatId, long priceMinor) {}
}
