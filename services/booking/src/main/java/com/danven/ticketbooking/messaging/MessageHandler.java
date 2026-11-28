package com.danven.ticketbooking.messaging;

/** Domain handler invoked inside the receipt/effects/outbox database transaction. */
public interface MessageHandler {
    default boolean supports(MessageContracts.Message message) {
        return "occurrence".equals(message.aggregateType());
    }

    /**
     * Applies domain effects inside the caller's receipt/effects/outbox transaction.
     *
     * @param message authenticated envelope after transport/sequence validation
     * @throws MessageContracts.Invalid unsupported or conflicting business contract
     */
    void apply(MessageContracts.Message message);
}
