package com.danven.payment.messaging;

import java.time.Instant;
import java.util.UUID;

/**
 * Version-one Payment wire records ({@code contracts/v1/payment-message.schema.json}); not persistence entities.
 * Consumed numeric fields are boxed so a missing value is rejected rather than silently read as zero.
 */
public final class PaymentMessageContracts {
    /** Booking writes, Payment reads; key = checkout ID. */
    public static final String COMMAND_TOPIC = "payment.commands.v1";

    /** Payment writes, Booking reads; key = checkout ID. */
    public static final String RESULT_TOPIC = "payment.results.v1";

    private PaymentMessageContracts() {}

    /**
     * Versioned transport envelope; retries preserve its bytes and identity.
     *
     * @param messageId identity of this message
     * @param operationId stable business action; RequestPayment/RequestRefund retries reuse it
     * @param type RequestPayment, RequestRefund, GetPaymentOperationStatus, or a Payment result type
     * @param schemaVersion supported major wire version, currently one
     * @param producer booking for commands, payment for results
     * @param aggregateType always checkout
     * @param aggregateId checkout ID and Kafka routing key
     * @param sequence contiguous positive sequence in the producer's checkout stream for this topic
     * @param correlationId originating workflow
     * @param causationId immediately preceding message, or self for an unprompted state change
     * @param occurredAt source database time
     * @param payload command or result body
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
            Payload payload) {}

    /**
     * One payload shape for all Payment types; the type decides which fields are required or must be null.
     *
     * @param checkoutId bound checkout; must equal the envelope aggregate ID
     * @param purchase RequestPayment terms; null otherwise
     * @param paymentId RequestRefund target or the result's attempt; null for other commands
     * @param targetOperationId original operation for status queries/answers; null otherwise
     * @param operationType RequestPayment/RequestRefund in a status answer; null otherwise
     * @param outcome ACCEPTED or REJECTED in command results; ACCEPTED, REJECTED or UNKNOWN in status answers
     * @param reason stable rejection or UNKNOWN code; null on acceptance
     * @param payment authoritative attempt snapshot in results; null in commands
     * @param decidedAt Payment database decision time in results; null in commands
     */
    public record Payload(
            UUID checkoutId,
            Purchase purchase,
            UUID paymentId,
            UUID targetOperationId,
            String operationType,
            String outcome,
            String reason,
            PaymentState payment,
            Instant decidedAt) {}

    /**
     * Immutable purchase binding chosen by Booking; retries must repeat it exactly.
     *
     * @param amountMinor nonnegative SGD cents
     * @param currency SGD
     * @param holdDeadline original Inventory hold deadline; new attempts are rejected at or after it
     * @param previousPaymentId confirmed-declined predecessor for a successor attempt, otherwise null
     */
    public record Purchase(Long amountMinor, String currency, Instant holdDeadline, UUID previousPaymentId) {}

    /**
     * Versioned financial snapshot; consumers ignore a version at or below one already applied.
     *
     * @param paymentId Payment-owned attempt identity
     * @param checkoutId bound checkout
     * @param previousPaymentId declined predecessor, if any
     * @param amountMinor bound SGD cents
     * @param currency SGD
     * @param holdDeadline bound original deadline
     * @param status PENDING, DECLINED, SUCCEEDED, REFUND_PENDING or REFUNDED
     * @param version monotonic within this payment ID
     * @param actionRequired automatic recovery stopped and needs an operator; not proof of failure
     * @param attentionReason diagnostic when action is required, otherwise null
     * @param refundId Payment-owned refund identity, if one exists
     */
    public record PaymentState(
            UUID paymentId,
            UUID checkoutId,
            UUID previousPaymentId,
            long amountMinor,
            String currency,
            Instant holdDeadline,
            String status,
            long version,
            boolean actionRequired,
            String attentionReason,
            UUID refundId) {}

    /** Explicit contract rejection, quarantined; persistence and infrastructure exceptions remain retryable. */
    public static final class Invalid extends RuntimeException {
        /**
         * @param reason stable diagnostic stored with the quarantined record
         */
        public Invalid(String reason) {
            super(reason);
        }
    }

    /** A future sequence must wait for its predecessor, without acknowledging its offset. */
    public static final class Gap extends RuntimeException {}
}
