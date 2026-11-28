package com.danven.payment.messaging;

/** Domain handler invoked inside the receipt/effects/outbox database transaction. */
public interface MessageHandler {
    /**
     * Applies domain effects inside the caller's receipt/effects/outbox transaction.
     *
     * @param message authenticated envelope after transport/sequence validation
     * @throws PaymentMessageContracts.Invalid malformed payload or conflicting reuse of an operation identity
     */
    void apply(PaymentMessageContracts.Message message);
}
