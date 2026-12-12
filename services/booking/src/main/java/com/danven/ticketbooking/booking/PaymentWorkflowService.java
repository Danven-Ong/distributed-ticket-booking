package com.danven.ticketbooking.booking;

import static com.danven.ticketbooking.messaging.PaymentMessageContracts.*;

import com.danven.ticketbooking.messaging.MessageContracts.Invalid;
import com.danven.ticketbooking.messaging.PaymentResultHandler;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Booking's durable financial saga over Kafka. Payment results become versioned observations applied by
 * {@link CheckoutService#apply}, which fences stale, duplicate and non-current results. Aged work gets bounded status
 * queries; silence, UNKNOWN or a missing result never authorizes a successor attempt or compensation.
 */
@Service
public class PaymentWorkflowService implements PaymentResultHandler {
    static final int MAX_STATUS_QUERIES = 24;
    private static final Set<String> STATUSES = Set.of("PENDING", "DECLINED", "SUCCEEDED", "REFUND_PENDING", "REFUNDED");

    private final CheckoutRepository checkouts;
    private final CheckoutService service;
    private final PaymentCommandOutbox commands;

    PaymentWorkflowService(CheckoutRepository checkouts, CheckoutService service, PaymentCommandOutbox commands) {
        this.checkouts = checkouts;
        this.service = service;
        this.commands = commands;
    }

    /**
     * @param m authenticated Payment result, inside its receipt transaction
     * @throws Invalid malformed payload, unknown operation, or an operation bound to another checkout
     */
    @Override
    public void apply(Message m) {
        validate(m);
        var p = m.payload();
        switch (m.type()) {
            case "PaymentAccepted" -> observe(paymentRequest(m.operationId(), m.aggregateId()), p.payment());
            case "PaymentRejected" ->
                    reject(paymentRequest(m.operationId(), m.aggregateId()), "RequestPayment", p.reason());
            case "RefundAccepted" -> observe(refundRequest(m.operationId(), m.aggregateId()), p.payment());
            case "RefundRejected" -> reject(refundRequest(m.operationId(), m.aggregateId()), "RequestRefund", p.reason());
            // A state change may precede Booking learning the payment ID (migrated work); the original operation's
            // answer carries the same or a newer snapshot, so an unmatched change is safely ignored.
            case "PaymentStateChanged" ->
                    checkouts.byPayment(p.paymentId()).ifPresent(request -> observe(request, p.payment()));
            default -> status(m);
        }
    }

    private void status(Message m) {
        var p = m.payload();
        UUID target = p.targetOperationId();
        boolean refund = "RequestRefund".equals(p.operationType());
        UUID request =
                refund
                        ? refundRequest(target, m.aggregateId())
                        : checkouts.request(m.aggregateId(), target)
                                .map(CheckoutRepository.Request::id)
                                .or(() -> owned(checkouts.byRefundCommand(target), m.aggregateId()))
                                .orElseThrow(() -> new Invalid("Unknown payment operation"));
        switch (p.outcome()) {
            case "ACCEPTED" -> observe(request, p.payment());
            case "REJECTED" -> reject(request, p.operationType(), p.reason());
            default -> {
                /* UNKNOWN: Payment has no record yet. Keep waiting; never infer failure. */
            }
        }
    }

    private void observe(UUID request, PaymentState s) {
        service.apply(
                service.work(request),
                new PaymentObservation(
                        s.checkoutId(),
                        s.paymentId(),
                        s.previousPaymentId(),
                        s.amountMinor(),
                        s.currency(),
                        s.holdDeadline(),
                        s.status(),
                        s.version(),
                        s.actionRequired(),
                        s.refundId()),
                false);
    }

    private void reject(UUID request, String operationType, String reason) {
        if ("RequestPayment".equals(operationType) && "DEADLINE_EXPIRED".equals(reason)) {
            service.apply(service.work(request), null, true);
            return;
        }
        var r = checkouts.request(null, request).orElseThrow();
        if (!r.phase().equals("DONE") && !r.attention()) {
            checkouts.attention(request, truncate("Payment rejected " + operationType + ": " + reason));
        }
    }

    private UUID paymentRequest(UUID operation, UUID checkout) {
        return checkouts.request(checkout, operation)
                .map(CheckoutRepository.Request::id)
                .orElseThrow(() -> new Invalid("Unknown payment operation"));
    }

    private UUID refundRequest(UUID operation, UUID checkout) {
        return owned(checkouts.byRefundCommand(operation), checkout)
                .orElseThrow(() -> new Invalid("Unknown refund operation"));
    }

    private Optional<UUID> owned(Optional<UUID> request, UUID checkout) {
        return request.filter(id -> checkouts.request(checkout, id).isPresent());
    }

    /**
     * Bounded reconciliation: sends a still-owed original command (migrated HTTP-era work), otherwise one read-only
     * status query per aged request, and marks visible attention after {@value #MAX_STATUS_QUERIES} queries.
     */
    @Transactional(timeout = 10)
    public void reconcile() {
        reconcile(() -> {});
    }

    /**
     * @param onWork called once when checkouts are claimed, before the first is handled; the worker's pass span starts
     *     here
     * @see #reconcile()
     */
    @Transactional(timeout = 10)
    public void reconcile(Runnable onWork) {
        var claimed = checkouts.claim();
        if (!claimed.isEmpty()) {
            onWork.run();
        }
        for (UUID id : claimed) {
            var r = checkouts.request(null, id).orElseThrow();
            if (r.attention() || Set.of("DONE", "INVENTORY").contains(r.phase())) {
                continue;
            }
            if (r.phase().equals("HANDOFF") && !r.paymentSent()) {
                commands.requestPayment(id);
            } else if (r.phase().equals("REFUND") && !r.refundSent()) {
                commands.requestRefund(id);
            } else if (r.polls() > MAX_STATUS_QUERIES) {
                checkouts.attention(id, CheckoutRepository.STATUS_UNRESOLVED.formatted(MAX_STATUS_QUERIES));
            } else {
                commands.queryStatus(id);
            }
        }
    }

    /**
     * Payload rules for every consumed Payment result field.
     *
     * @param m envelope already validated by MessagingService
     * @throws Invalid malformed or misrouted payload
     */
    static void validate(Message m) {
        var p = m.payload();
        if (p.checkoutId() == null || !p.checkoutId().equals(m.aggregateId()) || p.decidedAt() == null) {
            throw new Invalid("Payment result routing mismatch");
        }
        boolean snapshot;
        switch (m.type()) {
            case "PaymentAccepted", "RefundAccepted" -> {
                if (!"ACCEPTED".equals(p.outcome()) || p.reason() != null) {
                    throw new Invalid("Invalid acceptance");
                }
                snapshot = true;
            }
            case "PaymentRejected", "RefundRejected" -> {
                if (!"REJECTED".equals(p.outcome()) || p.reason() == null || p.reason().isBlank()) {
                    throw new Invalid("Invalid rejection");
                }
                snapshot = false;
            }
            case "PaymentStateChanged" -> {
                if (p.outcome() != null || p.reason() != null) {
                    throw new Invalid("Invalid state change");
                }
                snapshot = true;
            }
            case "PaymentOperationStatus" -> {
                if (p.targetOperationId() == null
                        || p.outcome() == null
                        || !Set.of("ACCEPTED", "REJECTED", "UNKNOWN").contains(p.outcome())
                        || (!p.outcome().equals("ACCEPTED") && (p.reason() == null || p.reason().isBlank()))
                        || (!p.outcome().equals("UNKNOWN")
                                && (p.operationType() == null
                                        || !Set.of("RequestPayment", "RequestRefund").contains(p.operationType())))) {
                    throw new Invalid("Invalid status answer");
                }
                snapshot = p.outcome().equals("ACCEPTED");
            }
            default -> throw new Invalid("Unsupported payment result");
        }
        if (snapshot) {
            var s = p.payment();
            if (s == null
                    || s.paymentId() == null
                    || !s.paymentId().equals(p.paymentId())
                    || !m.aggregateId().equals(s.checkoutId())
                    || s.amountMinor() == null
                    || s.amountMinor() < 0
                    || !"SGD".equals(s.currency())
                    || s.holdDeadline() == null
                    || s.status() == null
                    || !STATUSES.contains(s.status())
                    || s.version() == null
                    || s.version() < 0
                    || s.actionRequired() == null) {
                throw new Invalid("Invalid payment snapshot");
            }
        }
    }

    private static String truncate(String value) {
        return value.substring(0, Math.min(200, value.length()));
    }
}
