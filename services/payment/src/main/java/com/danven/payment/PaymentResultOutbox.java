package com.danven.payment;

import static com.danven.payment.messaging.PaymentMessageContracts.*;

import com.danven.payment.messaging.MessagingService;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Stages Payment results in the transactional outbox; OutboxRelayWorker publishes them later. Exists only when
 * Payment messaging is enabled, so disabled mode writes no outbox rows.
 */
@Component
@ConditionalOnProperty(name = "payment.messaging.enabled", havingValue = "true")
class PaymentResultOutbox {
    private final PaymentRepository repository;
    private final MessagingService messages;

    PaymentResultOutbox(PaymentRepository repository, MessagingService messages) {
        this.repository = repository;
        this.messages = messages;
    }

    /**
     * Stages PaymentStateChanged for the attempt's current stored version, inside the caller's transaction. The
     * message ID is derived from payment and version, so a version can never be emitted twice.
     *
     * @param client owning integration
     * @param payment attempt whose stored version just advanced
     */
    void stateChanged(String client, UUID payment) {
        var state = state(client, payment);
        UUID id =
                UUID.nameUUIDFromBytes(
                        ("PaymentStateChanged:" + payment + ":" + state.version()).getBytes(StandardCharsets.UTF_8));
        var now = repository.now();
        messages.enqueueResult(
                id,
                "PaymentStateChanged",
                payment,
                payment,
                id,
                now,
                new Payload(state.checkoutId(), null, payment, null, null, null, null, state, now));
    }

    /**
     * Stages the answer to one Booking command inside the caller's receipt transaction.
     *
     * @param source command being answered
     * @param type result type
     * @param operation answered operation ID
     * @param targetOperation original operation for status answers, otherwise null
     * @param operationType original command type for status answers, otherwise null
     * @param outcome ACCEPTED, REJECTED or UNKNOWN
     * @param reason rejection/unknown code, or null on acceptance
     * @param payment attempt to snapshot, or null
     */
    void reply(
            Message source,
            String type,
            UUID operation,
            UUID targetOperation,
            String operationType,
            String outcome,
            String reason,
            UUID payment) {
        var now = repository.now();
        var state = payment == null ? null : state(PaymentMessageHandler.CLIENT, payment);
        messages.enqueueResult(
                UUID.randomUUID(),
                type,
                operation,
                source.correlationId(),
                source.messageId(),
                now,
                new Payload(
                        source.aggregateId(),
                        null,
                        payment,
                        targetOperation,
                        operationType,
                        outcome,
                        reason,
                        state,
                        now));
    }

    private PaymentState state(String client, UUID payment) {
        var view = repository.find(client, payment).orElseThrow();
        return new PaymentState(
                view.paymentId(),
                view.checkoutId(),
                view.previousPaymentId(),
                view.amountMinor(),
                view.currency(),
                view.holdDeadline(),
                view.status(),
                view.version(),
                view.actionRequired(),
                repository.attentionReason(payment).orElse(null),
                view.refundId());
    }
}
