package com.danven.ticketbooking.messaging;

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
 */
public record OutboxDelivery(UUID id, UUID aggregate, String topic, String body, UUID lease) {}
