package com.danven.payment.messaging;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/**
 * Version-one payment fact records ({@code contracts/v1/payment-fact.schema.json}); wire records, not persistence
 * entities. Each fact is the complete current state of one attempt, so a consumer keeps the highest sequence per key.
 */
public final class PaymentFactContracts {
    /** Payment writes, Reporting reads; compacted; key = payment ID. */
    public static final String TOPIC = "payment.facts.v1";

    /** Outbox stream; its per-payment sequence is the fact version. */
    public static final String STREAM = "payment-facts";

    /** Statuses after a provider capture; a refund never un-captures. */
    public static final Set<String> CAPTURED = Set.of("SUCCEEDED", "REFUND_PENDING", "REFUNDED");

    private PaymentFactContracts() {}

    /**
     * Fact envelope, shaped like the other v1 envelopes.
     *
     * @param messageId identity of this fact version
     * @param operationId equals messageId; a fact is not a business operation
     * @param type always PaymentFact
     * @param schemaVersion one
     * @param producer always payment
     * @param aggregateType always payment
     * @param aggregateId payment ID, Kafka key and compaction key
     * @param sequence fact version per payment, starting at one
     * @param correlationId bound checkout ID
     * @param causationId equals messageId
     * @param occurredAt Payment database time the fact was staged
     * @param payload complete attempt state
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
            PaymentFact payload) {}

    /**
     * Complete current attempt state with Payment's cash-flow meaning. Captured minus refunded is cash flow, not
     * recognized revenue.
     *
     * @param paymentId attempt identity; equals the envelope aggregate ID
     * @param checkoutId bound Booking checkout, used for occurrence attribution
     * @param previousPaymentId confirmed-declined predecessor, or null
     * @param amountMinor attempt amount in SGD cents
     * @param currency SGD
     * @param status PENDING, DECLINED, SUCCEEDED, REFUND_PENDING or REFUNDED
     * @param paymentVersion stored attempt version, informational; consumers order by sequence
     * @param capturedMinor amountMinor once captured, otherwise zero
     * @param refundedMinor amountMinor once REFUNDED, otherwise zero; refunds are full
     * @param refundId refund identity once requested, or null
     */
    public record PaymentFact(
            UUID paymentId,
            UUID checkoutId,
            UUID previousPaymentId,
            long amountMinor,
            String currency,
            String status,
            long paymentVersion,
            long capturedMinor,
            long refundedMinor,
            UUID refundId) {}
}
