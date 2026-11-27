package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.UUID;

/** Cancellation intent/result and separate financial observation; only CANCELLED is a completed cancellation. */
public record CancellationResponse(
        UUID id, UUID bookingId, Instant cancelledAt, String status, Refund refund, String reason) {
    public CancellationResponse(UUID id, UUID bookingId, Instant cancelledAt, String status, Refund refund) {
        this(id, bookingId, cancelledAt, status, refund, null);
    }

    public record Refund(
            String status, long amountMinor, String currency, Instant observedAt, boolean actionRequired) {}
}
