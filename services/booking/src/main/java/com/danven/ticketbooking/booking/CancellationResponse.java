package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.UUID;

/** Cancellation is final; refund progress is a time-stamped payment-service observation. */
public record CancellationResponse(UUID id, UUID bookingId, Instant cancelledAt, String status, Refund refund) {
    public record Refund(
            String status, long amountMinor, String currency, Instant observedAt, boolean actionRequired) {}
}
