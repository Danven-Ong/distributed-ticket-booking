package com.danven.messaging;

/**
 * A service's live processing path for the topics it consumes, reused to replay a quarantined record. Implemented by the
 * service's Kafka listeners, so a replay runs exactly the validation, receipt and effect code a delivery would.
 */
public interface QuarantineReplayHandler {
    /**
     * @param topic source topic of a quarantined record
     * @return whether this handler consumes it
     */
    boolean supports(String topic);

    /**
     * Processes the stored record like a late delivery, inside the caller's transaction.
     *
     * @param topic source topic
     * @param key original Kafka key, or null if it was never stored
     * @param raw original bytes
     * @throws InvalidMessageException the record still fails validation or conflicts with applied state
     * @throws SequenceGapException its predecessor has not been applied yet
     */
    void replay(String topic, String key, byte[] raw);
}
