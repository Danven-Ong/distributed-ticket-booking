package com.danven.reporting.messaging;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

/**
 * Consumer-side v1 fact records ({@code contracts/v1/checkout-fact.schema.json} and {@code payment-fact.schema.json}).
 * Wire records, not persistence entities. Each fact is the complete current state of one aggregate; {@code sequence} is
 * its version.
 */
public final class ReportingFactContracts {
    /** Booking's checkout facts, keyed by checkout ID. */
    public static final String CHECKOUT_TOPIC = "booking.facts.v1";

    /** Payment's payment-attempt facts, keyed by payment ID. */
    public static final String PAYMENT_TOPIC = "payment.facts.v1";

    /** Checkout resolutions in the v1 contract. */
    public static final Set<String> RESOLUTIONS = Set.of("OPEN", "CONFIRMED", "REFUND_REQUIRED", "EXPIRED", "CANCELLED");

    /** Payment statuses in the v1 contract. */
    public static final Set<String> STATUSES = Set.of("PENDING", "DECLINED", "SUCCEEDED", "REFUND_PENDING", "REFUNDED");

    /** Statuses whose attempt amount has been captured. */
    public static final Set<String> CAPTURED = Set.of("SUCCEEDED", "REFUND_PENDING", "REFUNDED");

    private ReportingFactContracts() {}

    /** Validated fact of either source. */
    public sealed interface FactMessage permits CheckoutFactMessage, PaymentFactMessage {
        /** @return projection source: {@code booking} or {@code payment} */
        String source();

        /** @return checkout or payment ID; the Kafka key */
        UUID aggregateId();

        /** @return fact version per aggregate, starting at one */
        long sequence();

        /** @return producer database time the fact was staged */
        Instant occurredAt();
    }

    /**
     * @param messageId identity of this fact version
     * @param aggregateId checkout ID
     * @param sequence fact version
     * @param occurredAt Booking database time
     * @param payload complete checkout state
     */
    public record CheckoutFactMessage(
            UUID messageId, UUID aggregateId, long sequence, Instant occurredAt, CheckoutFact payload)
            implements FactMessage {
        @Override
        public String source() {
            return "booking";
        }
    }

    /**
     * @param messageId identity of this fact version
     * @param aggregateId payment ID
     * @param sequence fact version
     * @param occurredAt Payment database time
     * @param payload complete payment-attempt state
     */
    public record PaymentFactMessage(
            UUID messageId, UUID aggregateId, long sequence, Instant occurredAt, PaymentFact payload)
            implements FactMessage {
        @Override
        public String source() {
            return "payment";
        }
    }

    /**
     * @param checkoutId checkout, equal to the aggregate ID
     * @param occurrenceId event occurrence the seats belong to
     * @param seatCount 1-6 seats
     * @param amountMinor purchase amount in minor units
     * @param currency always SGD
     * @param resolution checkout resolution
     * @param bookingId set exactly for CONFIRMED and CANCELLED
     * @param confirmedAt set exactly when bookingId is set
     * @param cancelledAt set exactly for CANCELLED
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

    /**
     * @param paymentId payment attempt, equal to the aggregate ID
     * @param checkoutId checkout this attempt pays for; joins to the checkout projection
     * @param previousPaymentId declined predecessor attempt, or null
     * @param amountMinor attempt amount in minor units
     * @param currency always SGD
     * @param status financial status
     * @param paymentVersion Payment's stored attempt version, informational
     * @param capturedMinor amount once captured, otherwise 0
     * @param refundedMinor amount once refunded, otherwise 0
     * @param refundId refund identity, or null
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
