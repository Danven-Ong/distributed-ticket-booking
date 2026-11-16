package com.danven.inventory.messaging;

/** Domain handler invoked inside the receipt/effects/outbox database transaction. */
public interface MessageHandler {
    void apply(MessageContracts.Message message);
}
