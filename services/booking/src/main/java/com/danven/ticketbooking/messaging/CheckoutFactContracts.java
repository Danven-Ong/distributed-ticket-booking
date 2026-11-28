package com.danven.ticketbooking.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Version-one checkout fact records ({@code contracts/v1/checkout-fact.schema.json}); wire records, not persistence
 * entities. Each fact is the complete current checkout state, so a consumer keeps the highest sequence per key.
 */
public final class CheckoutFactContracts {
    /** Booking writes, Reporting reads; compacted; key = checkout ID. */
    public static final String TOPIC = "booking.facts.v1";

    /** Outbox stream; its per-checkout sequence is the fact version. */
    public static final String STREAM = "checkout-facts";

    private CheckoutFactContracts() {}

    /**
     * Fact envelope, shaped like the other v1 envelopes.
     *
     * @param messageId identity of this fact version
     * @param operationId equals messageId; a fact is not a business operation
     * @param type always CheckoutFact
     * @param schemaVersion one
     * @param producer always booking
     * @param aggregateType always checkout
     * @param aggregateId checkout ID, Kafka key and compaction key
     * @param sequence fact version per checkout, starting at one
     * @param correlationId checkout ID
     * @param causationId equals messageId
     * @param occurredAt Booking database time the fact was staged
     * @param payload complete checkout state
     */
    public record Message(
            UUID messageId,
            UUID operationId,
            String type,
            int schemaVersion,
            String producer,
            String aggregateType,
            UUID aggregateId,
            long sequence,
            UUID correlationId,
            UUID causationId,
            Instant occurredAt,
            CheckoutFact payload) {}

    /**
     * Complete current checkout state.
     *
     * @param checkoutId checkout identity; equals the envelope aggregate ID
     * @param occurrenceId catalog occurrence of the checkout's hold
     * @param seatCount seats purchased, one to six
     * @param amountMinor checkout total in SGD cents
     * @param currency SGD
     * @param resolution OPEN, CONFIRMED, REFUND_REQUIRED, EXPIRED or CANCELLED
     * @param bookingId confirmed booking, set exactly when CONFIRMED or CANCELLED
     * @param confirmedAt Inventory-accepted confirmation time, set with bookingId
     * @param cancelledAt Inventory-accepted cancellation time, set exactly when CANCELLED
     * @param createdAt checkout creation time
     */
    public record CheckoutFact(
            UUID checkoutId,
            UUID occurrenceId,
            int seatCount,
            long amountMinor,
            String currency,
            String resolution,
            UUID bookingId,
            Instant confirmedAt,
            Instant cancelledAt,
            Instant createdAt) {}
}
