package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.UUID;

/** Booking-owned durable work snapshot. An HTTP adapter delivers it without defining application policy. */
public record PaymentCommand(
        UUID id,
        UUID checkout,
        long amount,
        String currency,
        Instant deadline,
        UUID previous,
        UUID payment,
        String phase,
        UUID refundCommand,
        boolean attention,
        long generation) {}
