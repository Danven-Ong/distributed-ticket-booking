package com.danven.payment;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Financial decisions and local transaction boundaries. SQL belongs to PaymentRepository. Booking's commands arrive
 * only through Kafka (PaymentMessageHandler); HTTP is limited to authenticated read-only diagnostics.
 */
@Service
public class PaymentService {
    private final PaymentRepository repository;
    private final Duration budget;
    private final PaymentResultOutbox results;
    private final PaymentFactOutbox facts;

    PaymentService(
            PaymentRepository repository,
            @Value("${payment.recovery-budget:PT2M}") Duration budget,
            PaymentResultOutbox results,
            PaymentFactOutbox facts) {
        if (budget.isNegative() || budget.isZero()) {
            throw new IllegalArgumentException("Positive recovery budget required");
        }
        this.repository = repository;
        this.budget = budget;
        this.results = results;
        this.facts = facts;
    }

    /**
     * Persists one intended attempt before contacting the provider; commands sharing a predecessor converge. Runs
     * inside the caller's receipt transaction and returns business rejections, so the receipt and a durable rejection
     * commit together.
     *
     * @param client authenticated integration
     * @param checkout external checkout identity
     * @param key stable command identity, already validated by the caller
     * @param input immutable purchase terms
     * @return accepted (new, converged or replayed) payment, or a rejection with a stable reason
     * @throws RuntimeException database or infrastructure failure; the caller must roll back and retry
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Decision decidePayment(String client, UUID checkout, String key, AttemptInput input) {
        repository.limitWaits();
        Instant deadline = input.holdDeadline().truncatedTo(ChronoUnit.MICROS);
        String binding = paymentBinding(checkout, input);
        var command = repository.claimCommand(client, "ATTEMPT", key, binding);
        if (!command.binding().equals(binding)) {
            return Rejected.COMMAND_BINDING_CHANGED;
        }
        if (command.payment() != null) {
            return new Accepted(view(client, command.payment()), false);
        }

        repository.initializeCheckout(client, checkout, input.amountMinor(), input.currency(), deadline);
        var group = group(client, checkout, true);
        if (group.amount() != input.amountMinor()
                || !group.currency().equals(input.currency())
                || !group.deadline().equals(deadline)) {
            return new Rejected("PURCHASE_BINDING_CHANGED", "Purchase binding changed");
        }

        Optional<UUID> existing;
        if (input.previousPaymentId() == null) {
            existing = repository.initial(client, checkout);
        } else {
            var previous = repository.find(client, input.previousPaymentId());
            if (previous.isEmpty()) {
                return new Rejected("UNKNOWN_PREDECESSOR", "Unknown predecessor");
            }
            if (!previous.get().checkoutId().equals(checkout) || !previous.get().status().equals("DECLINED")) {
                return new Rejected("PREDECESSOR_NOT_DECLINED", "Predecessor is not confirmed declined");
            }
            existing = repository.successor(input.previousPaymentId());
            if (existing.isEmpty() && !input.previousPaymentId().equals(group.current())) {
                return new Rejected("PREDECESSOR_NOT_CURRENT", "Predecessor is not current");
            }
        }

        boolean created = existing.isEmpty();
        UUID id;
        if (created) {
            if (!group.deadline().isAfter(repository.now())) {
                return Rejected.DEADLINE_EXPIRED;
            }
            id = UUID.randomUUID();
            repository.createAttempt(id, client, checkout, input.previousPaymentId());
            // A new attempt is current state too: its version-0 PENDING fact commits with the attempt.
            facts.changed(client, id);
        } else {
            id = existing.orElseThrow();
        }
        repository.bindCommand(client, "ATTEMPT", key, id);
        return new Accepted(view(client, id), created);
    }

    /**
     * Decides a full refund from Booking's durable compensation decision inside the caller's transaction; silence
     * never triggers refunds. No hold deadline applies: an owed refund is never rejected for lateness.
     *
     * @param client authenticated integration
     * @param payment payment identity to compensate
     * @param checkout bound booking checkout identity
     * @param key durable refund command identity, already validated by the caller
     * @return accepted (new or existing) refund work, or a rejection with a stable reason
     * @throws RuntimeException database or infrastructure failure; the caller must roll back and retry
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public Decision decideRefund(String client, UUID payment, UUID checkout, String key) {
        repository.limitWaits();
        var command = repository.claimCommand(client, "REFUND", key, refundBinding(checkout, payment));
        if (!command.binding().equals(refundBinding(checkout, payment))) {
            return Rejected.COMMAND_BINDING_CHANGED;
        }
        if (command.payment() != null) {
            return new Accepted(view(client, command.payment()), false);
        }
        var found = repository.find(client, payment);
        if (found.isEmpty()) {
            return new Rejected("PAYMENT_NOT_FOUND", "Payment not found");
        }
        if (!found.get().checkoutId().equals(checkout)) {
            return new Rejected("REFUND_CHECKOUT_MISMATCH", "Refund checkout mismatch");
        }

        var group = group(client, checkout, true);
        var current = view(client, payment);
        if (!payment.equals(group.current())
                || !Set.of("SUCCEEDED", "REFUND_PENDING", "REFUNDED").contains(current.status())) {
            return new Rejected("PAYMENT_NOT_REFUNDABLE", "Payment is not refundable");
        }
        boolean created = current.refundId() == null;
        if (created) {
            repository.createRefund(UUID.randomUUID(), payment);
            repository.transition(payment, "REFUND_PENDING", true);
            stateChanged(client, payment);
        }
        repository.bindCommand(client, "REFUND", key, payment);
        return new Accepted(view(client, payment), created);
    }

    /**
     * @param client authenticated integration
     * @param payment financial identity
     * @return immutable binding and versioned state
     */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 10)
    public PaymentView view(String client, UUID payment) {
        return repository
                .find(client, payment)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment not found"));
    }

    /**
     * @param client authenticated integration
     * @param checkout external checkout
     * @return authoritative current payment
     */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 10)
    public PaymentView current(String client, UUID checkout) {
        return view(client, group(client, checkout, false).current());
    }

    /**
     * @return one due provider operation with a five-second durable lease
     */
    @Transactional(timeout = 10)
    public List<UUID> claim() {
        return repository.claim();
    }

    /**
     * @param payment leased financial operation
     * @return provider work without booking dependencies
     */
    @Transactional(readOnly = true, timeout = 10)
    public PaymentWork work(UUID payment) {
        String client = repository.clientFor(payment).orElseThrow();
        return new PaymentWork(client, view(client, payment));
    }

    /**
     * Applies only current unresolved work under the payment-checkout lock. Every stored version change also stages
     * a PaymentStateChanged result in the same transaction when messaging is enabled; stale observations and
     * unchanged polls change no version and emit nothing.
     *
     * @param work saved identity, revalidated here
     * @param result provider observation or null for unavailable/invalid transport
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public void apply(PaymentWork work, ProviderObservation result) {
        repository.limitWaits();
        var group = group(work.client(), work.payment().checkoutId(), true);
        UUID id = work.payment().paymentId();
        var current = view(work.client(), id);
        if (!current.status().equals(work.payment().status())
                || current.version() != work.payment().version()
                || !id.equals(group.current())
                || current.actionRequired()
                || !Set.of("PENDING", "REFUND_PENDING").contains(current.status())) {
            return;
        }
        if (result != null
                && (!id.equals(result.id())
                        || group.amount() != result.amountMinor()
                        || !group.currency().equals(result.currency()))) {
            repository.attention(id, "Provider purchase binding mismatch");
            stateChanged(work.client(), id);
            return;
        }
        if (result != null
                && current.status().equals("PENDING")
                && Set.of("SUCCEEDED", "DECLINED").contains(result.status())) {
            repository.transition(id, result.status(), false);
            stateChanged(work.client(), id);
            return;
        }
        if (result != null && current.status().equals("REFUND_PENDING") && result.status().equals("REFUNDED")) {
            repository.transition(id, "REFUNDED", false);
            stateChanged(work.client(), id);
            return;
        }
        var phase = repository.phase(id);
        if (Duration.between(phase.started(), repository.now()).compareTo(budget) >= 0) {
            repository.attention(id, "Financial recovery budget exhausted");
            stateChanged(work.client(), id);
            return;
        }
        int seconds = Math.min(10, 1 << Math.min(4, Math.max(0, phase.polls() - 1)));
        repository.backoff(
                id, seconds, result == null ? "Provider unavailable or invalid" : "Provider outcome pending");
    }

    /**
     * @param checkout external checkout
     * @param input purchase terms
     * @return command binding shared by HTTP and Kafka, so the same operation key converges across transports
     */
    static String paymentBinding(UUID checkout, AttemptInput input) {
        return checkout
                + ":"
                + input.previousPaymentId()
                + ":"
                + input.amountMinor()
                + ":"
                + input.currency()
                + ":"
                + input.holdDeadline().truncatedTo(ChronoUnit.MICROS);
    }

    static String refundBinding(UUID checkout, UUID payment) {
        return checkout + ":" + payment;
    }

    /** Every stored version advance stages both Booking's coordination result and the public fact. */
    private void stateChanged(String client, UUID payment) {
        results.stateChanged(client, payment);
        facts.changed(client, payment);
    }

    private PaymentRepository.Group group(String client, UUID checkout, boolean lock) {
        return repository
                .group(client, checkout, lock)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Checkout not found"));
    }

    /**
     * Purchase terms from a RequestPayment command.
     *
     * @param amountMinor nonnegative SGD cents
     * @param currency SGD
     * @param holdDeadline original hold deadline
     * @param previousPaymentId confirmed-declined predecessor, or null
     */
    public record AttemptInput(long amountMinor, String currency, Instant holdDeadline, UUID previousPaymentId) {}

    /** Result of a financial command decision; infrastructure failures are thrown, never returned. */
    public sealed interface Decision permits Accepted, Rejected {}

    /**
     * @param payment new, converged or previously bound financial state
     * @param created true only when this decision created the attempt or refund
     */
    public record Accepted(PaymentView payment, boolean created) implements Decision {}

    /**
     * Definitive business rejection; nothing was accepted.
     *
     * @param reason stable machine-readable code
     * @param detail human-readable diagnostic
     */
    public record Rejected(String reason, String detail) implements Decision {
        static final Rejected COMMAND_BINDING_CHANGED =
                new Rejected("COMMAND_BINDING_CHANGED", "Command key binding changed");
        static final Rejected DEADLINE_EXPIRED = new Rejected("DEADLINE_EXPIRED", "New payment deadline expired");
    }
}
