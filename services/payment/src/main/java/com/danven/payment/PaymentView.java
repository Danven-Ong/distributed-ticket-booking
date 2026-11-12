package com.danven.payment;

import java.time.Instant;
import java.util.UUID;

/** Financial snapshot with immutable purchase binding and a version monotonic within this payment ID. */
public record PaymentView(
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
