package com.danven.ticketbooking.booking;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.*;
import java.util.*;

/** Booking authority: durable service commands and local inventory decisions, never provider financial logic. */
@Service
public class CheckoutService {
    private final CheckoutRepository repository;
    private final HoldRepository holds;
    private final Duration budget;

    public CheckoutService(
            CheckoutRepository repository,
            HoldRepository holds,
            @Value("${payment.recovery-budget:PT2M}") Duration budget) {
        if (budget.isNegative() || budget.isZero()) {
            throw new IllegalArgumentException("Positive recovery budget required");
        }
        this.repository = repository;
        this.holds = holds;
        this.budget = budget;
    }

    /**
     * @param owner trusted session owner
     * @param key account-scoped checkout request key
     * @param holdId owned active hold
     * @return saved checkout and durable initial handoff, without making an HTTP call
     * @throws ResponseStatusException 400 invalid key, 404 ownership, 409 inactive hold or key mismatch
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public Creation create(UUID owner, String key, UUID holdId) {
        validate(key);
        holds.limitWaits();
        repository.lockAccount(owner);

        var known = repository.key(owner, "CHECKOUT", key);
        if (known.isPresent()) {
            bind(known.get(), holdId.toString());
            return new Creation(get(owner, known.get().checkout()), false);
        }

        var hold = hold(owner, holdId, true);
        var existing = repository.forHold(holdId);
        boolean created = existing.isEmpty();
        UUID id;
        if (created) {
            active(owner, hold);
            var prices = repository.prices(holdId);
            long amount = 0;
            try {
                for (var p : prices) {
                    amount = Math.addExact(amount, p.priceMinor());
                }
            } catch (ArithmeticException e) {
                throw conflict("Purchase amount exceeds supported range");
            }
            id = UUID.randomUUID();
            repository.create(id, owner, hold, amount, prices);
            repository.newRequest(id, null);
        } else {
            id = existing.orElseThrow();
        }

        var row = owned(owner, id, false);
        repository.saveKey(owner, "CHECKOUT", key, holdId.toString(), id, row.current());
        return new Creation(get(owner, id), created);
    }

    /**
     * @param owner trusted session owner
     * @param checkout owned checkout
     * @param previous observed confirmed-declined payment identity
     * @param key stable retry key bound to checkout and predecessor
     * @return new durable handoff or the original successor request; payment assigns the financial ID later
     * @throws ResponseStatusException 409 for unresolved predecessor, inactive hold or changed binding
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public RequestCreation retry(UUID owner, UUID checkout, UUID previous, String key) {
        validate(key);
        holds.limitWaits();
        repository.lockAccount(owner);

        String binding = checkout + ":" + previous;
        var known = repository.key(owner, "ATTEMPT", key);
        if (known.isPresent()) {
            bind(known.get(), binding);
            return new RequestCreation(request(owner, checkout, known.get().request()), false);
        }

        var row = owned(owner, checkout, true);
        var successor = repository.successor(previous);
        UUID id;
        boolean created = successor.isEmpty();
        if (created) {
            var current = repository.request(checkout, row.current()).orElseThrow();
            if (!row.resolution().equals("OPEN")
                    || !previous.equals(current.payment())
                    || !"DECLINED".equals(current.status())
                    || !current.phase().equals("DONE")) {
                throw conflict("Current payment is not confirmed declined");
            }
            active(owner, hold(owner, row.hold(), true));
            id = repository.newRequest(checkout, previous);
        } else {
            id = successor.orElseThrow();
            if (repository.request(checkout, id).isEmpty()) {
                throw conflict("Predecessor does not belong to checkout");
            }
        }

        repository.saveKey(owner, "ATTEMPT", key, binding, checkout, id);
        return new RequestCreation(request(owner, checkout, id), created);
    }

    /**
     * @param owner trusted account
     * @param id checkout ID
     * @return terms and time-stamped payment observation
     */
    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 10)
    public CheckoutResponse get(UUID owner, UUID id) {
        var row = owned(owner, id, false);
        return repository.response(row, hold(owner, row.hold(), false));
    }

    /**
     * @param owner trusted account
     * @param checkout checkout ID
     * @param id booking request ID
     * @return original handoff result, including historical requests
     */
    @Transactional(readOnly = true, timeout = 10)
    public CheckoutResponse.PaymentRequest request(UUID owner, UUID checkout, UUID id) {
        owned(owner, checkout, false);
        return repository
                .request(checkout, id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Payment request not found"))
                .view();
    }

    /**
     * @return one due booking coordination operation with a crash-recovery lease
     */
    @Transactional(timeout = 10)
    public List<UUID> claim() {
        return repository.claim();
    }

    /**
     * @param id leased request
     * @return immutable command snapshot; service revalidates before applying observations
     */
    @Transactional(readOnly = true, timeout = 10)
    public PaymentCommand work(UUID id) {
        var request = repository.request(null, id).orElseThrow();
        var row = repository.row(request.checkout(), null, false).orElseThrow();
        return new PaymentCommand(
                id,
                row.id(),
                row.amount(),
                row.currency(),
                row.deadline(),
                request.previous(),
                request.payment(),
                request.phase(),
                request.refundCommand(),
                request.attention(),
                request.generation());
    }

    /**
     * @param work immutable command snapshot, including generation and phase for stale-result fencing
     * @param result authenticated payment observation or null for uncertain HTTP
     * @param deadlineRejected definitive payment API rejection before new-attempt acceptance
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public void apply(PaymentCommand work, PaymentObservation result, boolean deadlineRejected) {
        UUID id = work.id();
        holds.limitWaits();
        var initial = repository.request(null, id).orElseThrow();
        var row = repository.row(initial.checkout(), null, true).orElseThrow();
        var request = repository.request(row.id(), id).orElseThrow();
        if (!row.current().equals(id)
                || request.phase().equals("DONE")
                || request.attention()
                || request.generation() != work.generation()
                || !request.phase().equals(work.phase())) {
            return;
        }

        if (deadlineRejected && request.phase().equals("HANDOFF") && request.payment() == null) {
            repository.resolution(row.id(), "EXPIRED");
            repository.phase(id, "DONE", false);
            return;
        }

        if (result != null) {
            boolean binding =
                    result.checkoutId().equals(row.id())
                            && result.amountMinor() == row.amount()
                            && result.currency().equals(row.currency())
                            && result.holdDeadline().equals(row.deadline())
                            && Objects.equals(result.previousPaymentId(), request.previous())
                            && (request.payment() == null || request.payment().equals(result.paymentId()));
            if (!binding) {
                repository.attention(id, "Payment API purchase binding mismatch");
                return;
            }
            if (result.version() < request.version()) {
                return;
            }
            if (result.version() == request.version()
                    && request.status() != null
                    && !request.status().equals(result.status())) {
                repository.attention(id, "Inconsistent payment version");
                return;
            }
            if (request.phase().equals("REFUND") && Set.of("PENDING", "DECLINED").contains(result.status())) {
                repository.attention(id, "Unexpected financial state during refund");
                return;
            }
            repository.observe(id, result);
            if (result.status().equals("DECLINED")) {
                repository.phase(id, "DONE", false);
                return;
            }
            if (result.status().equals("SUCCEEDED") && row.resolution().equals("OPEN")) {
                var hold = hold(row.owner(), row.hold(), true);
                holds.lockSeats(hold.occurrenceId(), hold.seatIds());
                if (row.deadline().isAfter(holds.now()) && holds.activeAndOwned(row.owner(), hold.id())) {
                    repository.confirm(row, hold);
                    repository.phase(id, "DONE", false);
                } else {
                    repository.resolution(row.id(), "REFUND_REQUIRED");
                    repository.refund(id);
                }
                return;
            }
            if (result.status().equals("REFUNDED")
                    && Set.of("REFUND_REQUIRED", "CANCELLED").contains(row.resolution())) {
                repository.phase(id, "DONE", false);
                return;
            }
            if (Set.of("REFUND_PENDING", "REFUNDED").contains(result.status())
                    && !Set.of("REFUND_REQUIRED", "CANCELLED").contains(row.resolution())) {
                repository.attention(id, "Unexpected compensation without booking decision");
                return;
            }
            if (request.phase().equals("HANDOFF")) {
                repository.phase(id, "POLL", true);
                return;
            }
        }

        if (Duration.between(request.phaseStarted(), holds.now()).compareTo(budget) >= 0) {
            repository.attention(id, "Booking payment coordination budget exhausted");
        } else {
            repository.backoff(
                    request, result == null ? "Payment service unavailable or invalid" : "Payment observation pending");
        }
    }

    private void active(UUID owner, HoldResponse hold) {
        holds.lockSeats(hold.occurrenceId(), hold.seatIds());
        if (!holds.activeAndOwned(owner, hold.id())) {
            throw conflict("Hold is no longer active and owned");
        }
    }

    private CheckoutRepository.Row owned(UUID owner, UUID id, boolean lock) {
        return repository
                .row(id, owner, lock)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Checkout not found"));
    }

    private HoldResponse hold(UUID owner, UUID id, boolean lock) {
        return holds.find(owner, id, lock)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Hold not found"));
    }

    private void validate(String key) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid Idempotency-Key");
        }
    }

    private void bind(CheckoutRepository.Key known, String binding) {
        if (!known.binding().equals(binding)) {
            throw conflict("Idempotency-Key is bound to another request");
        }
    }

    private static ResponseStatusException conflict(String detail) {
        return new ResponseStatusException(HttpStatus.CONFLICT, detail);
    }

    public record Creation(CheckoutResponse checkout, boolean created) {}

    public record RequestCreation(CheckoutResponse.PaymentRequest request, boolean created) {}
}
