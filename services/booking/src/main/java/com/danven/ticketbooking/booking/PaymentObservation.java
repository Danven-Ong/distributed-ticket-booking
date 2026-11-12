package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.UUID;

/** Booking-owned financial observation; contains no HTTP client or service implementation dependency. */
public record PaymentObservation(
        UUID checkoutId,
        UUID paymentId,
        UUID previousPaymentId,
        long amountMinor,
        String currency,
        Instant holdDeadline,
        String status,
        long version,
        boolean actionRequired,
        UUID refundId) {}
