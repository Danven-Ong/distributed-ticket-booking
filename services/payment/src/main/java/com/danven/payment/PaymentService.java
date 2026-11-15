package com.danven.payment;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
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
 * Financial decisions and local transaction boundaries. SQL belongs to PaymentRepository; HTTP belongs to the adapter.
 */
@Service
public class PaymentService {
    private final PaymentRepository repository;
    private final Duration budget;

    PaymentService(PaymentRepository repository, @Value("${payment.recovery-budget:PT2M}") Duration budget) {
        if (budget.isNegative() || budget.isZero()) {
            throw new IllegalArgumentException("Positive recovery budget required");
        }
        this.repository = repository;
        this.budget = budget;
    }

    /**
     * Persists one intended attempt before contacting the provider. Commands sharing a predecessor converge.
     *
     * @param client authenticated integration, never a caller-selected customer
     * @param checkout external booking checkout identity
     * @param key stable booking command ID
     * @param input immutable purchase terms and optional declined predecessor
     * @return new payment or saved result; replay remains available after expiry
     * @throws ResponseStatusException for changed command/purchase binding or an ineligible predecessor
     * @throws DeadlineExpired if new work was not accepted before its deadline
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public Accepted create(String client, UUID checkout, String key, AttemptInput input) {
        repository.limitWaits();
        Instant deadline = input.holdDeadline().truncatedTo(ChronoUnit.MICROS);
        String binding =
                checkout
                        + ":"
                        + input.previousPaymentId()
                        + ":"
                        + input.amountMinor()
                        + ":"
                        + input.currency()
                        + ":"
                        + deadline;
        var known = command(client, "ATTEMPT", key, binding);
        if (known.isPresent()) {
            return new Accepted(view(client, known.get()), false);
        }

        repository.initializeCheckout(client, checkout, input.amountMinor(), input.currency(), deadline);
        var group = group(client, checkout, true);
        if (group.amount() != input.amountMinor()
                || !group.currency().equals(input.currency())
                || !group.deadline().equals(deadline)) {
            throw conflict("Purchase binding changed");
        }

        Optional<UUID> existing;
        if (input.previousPaymentId() == null) {
            existing = repository.initial(client, checkout);
        } else {
            var previous =
                    repository
                            .find(client, input.previousPaymentId())
                            .orElseThrow(() -> conflict("Unknown predecessor"));
            if (!previous.checkoutId().equals(checkout) || !previous.status().equals("DECLINED")) {
                throw conflict("Predecessor is not confirmed declined");
            }
            existing = repository.successor(input.previousPaymentId());
            if (existing.isEmpty() && !input.previousPaymentId().equals(group.current())) {
                throw conflict("Predecessor is not current");
            }
        }

        boolean created = existing.isEmpty();
        UUID id;
        if (created) {
            if (!group.deadline().isAfter(repository.now())) {
                throw new DeadlineExpired();
            }
            id = UUID.randomUUID();
            repository.createAttempt(id, client, checkout, input.previousPaymentId());
        } else {
            id = existing.orElseThrow();
        }
        repository.bindCommand(client, "ATTEMPT", key, id);
        return new Accepted(view(client, id), created);
    }

    /**
     * Accepts a full refund from booking's durable compensation decision; silence never triggers refunds.
     *
     * @param client authenticated integration
     * @param payment payment identity to compensate
     * @param checkout bound booking checkout identity
     * @param key durable refund command identity
     * @return existing/new refund work without waiting for provider HTTP
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public Accepted refund(String client, UUID payment, UUID checkout, String key) {
        repository.limitWaits();
        var known = command(client, "REFUND", key, checkout + ":" + payment);
        if (known.isPresent()) {
            return new Accepted(view(client, known.get()), false);
        }
        if (!view(client, payment).checkoutId().equals(checkout)) {
            throw conflict("Refund checkout mismatch");
        }

        var group = group(client, checkout, true);
        var current = view(client, payment);
        if (!payment.equals(group.current())
                || !Set.of("SUCCEEDED", "REFUND_PENDING", "REFUNDED").contains(current.status())) {
            throw conflict("Payment is not refundable");
        }
        boolean created = current.refundId() == null;
        if (created) {
            repository.createRefund(UUID.randomUUID(), payment);
            repository.transition(payment, "REFUND_PENDING", true);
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
     * Applies only current unresolved work under the payment-checkout lock.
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
            return;
        }
        if (result != null
                && current.status().equals("PENDING")
                && Set.of("SUCCEEDED", "DECLINED").contains(result.status())) {
            repository.transition(id, result.status(), false);
            return;
        }
        if (result != null && current.status().equals("REFUND_PENDING") && result.status().equals("REFUNDED")) {
            repository.transition(id, "REFUNDED", false);
            return;
        }
        var phase = repository.phase(id);
        if (Duration.between(phase.started(), repository.now()).compareTo(budget) >= 0) {
            repository.attention(id, "Financial recovery budget exhausted");
            return;
        }
        int seconds = Math.min(10, 1 << Math.min(4, Math.max(0, phase.polls() - 1)));
        repository.backoff(
                id, seconds, result == null ? "Provider unavailable or invalid" : "Provider outcome pending");
    }

    private Optional<UUID> command(String client, String operation, String key, String binding) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid Idempotency-Key");
        }
        var command = repository.claimCommand(client, operation, key, binding);
        if (!command.binding().equals(binding)) {
            throw conflict("Command key binding changed");
        }
        return Optional.ofNullable(command.payment());
    }

    private PaymentRepository.Group group(String client, UUID checkout, boolean lock) {
        return repository
                .group(client, checkout, lock)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Checkout not found"));
    }

    private static ResponseStatusException conflict(String detail) {
        return new ResponseStatusException(HttpStatus.CONFLICT, detail);
    }

    public record AttemptInput(
            @jakarta.validation.constraints.PositiveOrZero long amountMinor,
            @jakarta.validation.constraints.Pattern(regexp = "SGD") @jakarta.validation.constraints.NotNull
                    String currency,
            @jakarta.validation.constraints.NotNull Instant holdDeadline,
            UUID previousPaymentId) {}

    public record Accepted(PaymentView payment, boolean created) {}

    static class DeadlineExpired extends RuntimeException {
        DeadlineExpired() {
            super("New payment deadline expired");
        }
    }
}
