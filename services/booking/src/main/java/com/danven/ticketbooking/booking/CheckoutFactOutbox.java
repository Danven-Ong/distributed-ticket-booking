package com.danven.ticketbooking.booking;

import com.danven.ticketbooking.messaging.MessagingService;

import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Stages a {@code CheckoutFact} in the outbox inside the caller's business transaction whenever a checkout is created
 * or its resolution changes. Facts are for independent projections (Reporting); no service coordinates from them.
 */
@Component
class CheckoutFactOutbox {
    private final CheckoutRepository checkouts;
    private final HoldRepository holds;
    private final MessagingService messages;

    CheckoutFactOutbox(CheckoutRepository checkouts, HoldRepository holds, MessagingService messages) {
        this.checkouts = checkouts;
        this.holds = holds;
        this.messages = messages;
    }

    /**
     * Call after the caller's state change, in the same transaction.
     *
     * @param checkout checkout whose complete current state becomes its next fact version
     */
    void changed(UUID checkout) {
        messages.checkoutFact(checkout, holds.now(), () -> checkouts.fact(checkout));
    }
}
