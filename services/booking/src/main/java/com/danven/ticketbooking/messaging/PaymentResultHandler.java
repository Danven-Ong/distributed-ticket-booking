package com.danven.ticketbooking.messaging;

/** Booking's financial workflow, invoked inside the Payment-result receipt transaction. */
public interface PaymentResultHandler {
    /**
     * Applies one Payment result inside the caller's receipt/effects/outbox transaction.
     *
     * @param message authenticated Payment result after envelope and sequence checks
     * @throws MessageContracts.Invalid malformed payload or a result that contradicts Booking's saved operation
     */
    void apply(PaymentMessageContracts.Message message);
}
