package com.danven.ticketbooking.booking;

import com.danven.ticketbooking.integrations.inventory.InventoryServiceClient;
import com.danven.ticketbooking.messaging.MessageContracts.HoldView;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

import java.time.*;
import java.util.*;

/**
 * Booking-owned workflow coordination; Inventory owns allocation and Payment owns financial decisions. Each new
 * payment request and its RequestPayment command commit together.
 */
@Service
public class CheckoutService {
    private static final Logger log = LoggerFactory.getLogger(CheckoutService.class);
    private final CheckoutRepository repository;
    private final HoldRepository holds;
    private final Duration budget;
    private final InventoryServiceClient inventory;
    private final InventoryWorkflowService workflows;
    private final PaymentCommandOutbox payments;
    private final CheckoutFactOutbox facts;
    private final TransactionTemplate tx;

    CheckoutService(
            CheckoutRepository repository,
            HoldRepository holds,
            InventoryServiceClient inventory,
            InventoryWorkflowService workflows,
            PaymentCommandOutbox payments,
            CheckoutFactOutbox facts,
            TransactionTemplate tx,
            @Value("${payment.recovery-budget:PT2M}") Duration budget) {
        if (budget.isNegative() || budget.isZero()) {
            throw new IllegalArgumentException("Positive recovery budget required");
        }
        this.inventory = inventory;
        this.workflows = workflows;
        this.payments = payments;
        this.facts = facts;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.repository = repository;
        this.holds = holds;
        this.budget = budget;
    }

    /**
     * @param owner trusted session owner
     * @param key account-scoped checkout request key
     * @param holdId owned active hold
     * @return saved checkout and durable initial payment handoff; the Inventory read occurs before local locks
     * @throws ResponseStatusException 400 invalid key, 404 ownership, 409 inactive hold or key mismatch
     */
    public Creation create(UUID owner, String key, UUID holdId) {
        validate(key);
        var known = repository.key(owner, "CHECKOUT", key);
        if (known.isEmpty() && holds.find(owner, holdId, false).isEmpty()) {
            throw new ResponseStatusException(
                    workflows.pendingHold(owner, holdId) ? HttpStatus.CONFLICT : HttpStatus.NOT_FOUND,
                    "Hold is pending or unavailable");
        }
        HoldView observation = known.isPresent() ? null : inventory.hold(owner, holdId);
        return tx.execute(s -> createLocal(owner, key, holdId, observation));
    }

    private Creation createLocal(UUID owner, String key, UUID holdId, HoldView observation) {
        validate(key);
        holds.limitWaits();
        repository.lockAccount(owner);

        var known = repository.key(owner, "CHECKOUT", key);
        if (known.isPresent()) {
            bind(known.get(), holdId.toString());
            return new Creation(get(owner, known.get().checkout()), false);
        }

        var hold = HoldService.response(observation);
        var existing = repository.forHold(holdId);
        boolean created = existing.isEmpty();
        UUID id;
        if (created) {
            active(owner, hold);
            var prices =
                    observation.prices().stream()
                            .map(p -> new CheckoutResponse.Price(p.seatId(), p.priceMinor()))
                            .toList();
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
            facts.changed(id);
            payments.requestPayment(repository.newRequest(id, null));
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
    public RequestCreation retry(UUID owner, UUID checkout, UUID previous, String key) {
        validate(key);
        var row = owned(owner, checkout, false);
        var known = repository.key(owner, "ATTEMPT", key);
        HoldView observation = known.isPresent() ? null : inventory.hold(owner, row.hold());
        return tx.execute(s -> retryLocal(owner, checkout, previous, key, observation));
    }

    private RequestCreation retryLocal(UUID owner, UUID checkout, UUID previous, String key, HoldView observation) {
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
            active(owner, HoldService.response(observation));
            id = repository.newRequest(checkout, previous);
            payments.requestPayment(id);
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
     * @param result authenticated Payment snapshot, or null when no observation is available
     * @param deadlineRejected definitive Payment rejection (DEADLINE_EXPIRED) before new-attempt acceptance
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public void apply(PaymentCommand work, PaymentObservation result, boolean deadlineRejected) {
        UUID id = work.id();
        holds.limitWaits();
        var initial = repository.request(null, id).orElseThrow();
        var row = repository.row(initial.checkout(), null, true).orElseThrow();
        var request = repository.request(row.id(), id).orElseThrow();
        // Booking stopped waiting, but the answer has now arrived (for example a result restored after Kafka lost
        // it): an authoritative outcome resumes the workflow. Attention for an inconsistency stays until a person acts.
        boolean answered =
                request.waitedOut()
                        && result != null
                        && Set.of("SUCCEEDED", "DECLINED", "REFUNDED").contains(result.status())
                        && result.version() >= request.version();
        if (!row.current().equals(id)
                || Set.of("DONE", "INVENTORY").contains(request.phase())
                || (request.attention() && !answered)
                || request.generation() != work.generation()
                || !request.phase().equals(work.phase())) {
            return;
        }
        if (answered) {
            repository.clearAttention(id);
            log.warn(
                    "Payment answer arrived after Booking stopped waiting; resuming checkout={} status={} version={}",
                    row.id(),
                    result.status(),
                    result.version());
            request = repository.request(row.id(), id).orElseThrow();
        }

        if (deadlineRejected && request.phase().equals("HANDOFF") && request.payment() == null) {
            repository.resolution(row.id(), "EXPIRED");
            facts.changed(row.id());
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
                repository.attention(id, "Payment purchase binding mismatch");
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
                var hold = hold(row.owner(), row.hold(), false);
                workflows.finalizePurchase(row, hold, repository.request(row.id(), id).orElseThrow());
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
            repository.attention(id, CheckoutRepository.BUDGET_EXHAUSTED);
        } else {
            repository.backoff(
                    request, result == null ? "Payment observation unavailable" : "Payment observation pending");
        }
    }

    private void active(UUID owner, HoldResponse hold) {
        if (!hold.status().equals("ACTIVE")) {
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
