package com.danven.messaging;

/**
 * Explicit contract rejection: the record is quarantined and its offset acknowledged. Persistence and infrastructure
 * exceptions must never use this type, so they stay retryable.
 */
public class InvalidMessageException extends RuntimeException {
    /**
     * @param reason stable diagnostic stored with the quarantined record
     */
    public InvalidMessageException(String reason) {
        super(reason);
    }
}
