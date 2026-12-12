package com.danven.messaging;

import java.util.UUID;

/**
 * Immutable local relay claim. Kafka network work happens after the claim transaction ends. This value is not part of
 * the Kafka message schema.
 *
 * @param id message identity
 * @param aggregate routing identity
 * @param topic destination topic
 * @param body immutable serialized message
 * @param lease fencing identity for completion or retry
 * @param traceParent context of the span that staged the message, or null; the publish span links to it
 * @param waitMillis time from staging to this claim
 */
public record OutboxDelivery(
        UUID id, UUID aggregate, String topic, String body, UUID lease, String traceParent, long waitMillis) {
    /** A claim without trace context. */
    public OutboxDelivery(UUID id, UUID aggregate, String topic, String body, UUID lease) {
        this(id, aggregate, topic, body, lease, null, 0);
    }
}
