package com.danven.ticketbooking.booking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import com.danven.ticketbooking.messaging.*;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import tools.jackson.databind.ObjectMapper;

import java.util.*;

/** Booking's durable Inventory coordination; finalization rejection and accepted cancellation queue a refund. */
@Service
public class InventoryWorkflowService implements MessageHandler {
    private final InventoryWorkflowRepository operations;
    private final MessagingService messages;
    private final HoldRepository holds;
    private final CheckoutRepository checkouts;
    private final CancellationRepository cancellations;
    private final PaymentCommandOutbox payments;
    private final CheckoutFactOutbox facts;
    private final ObjectMapper json;

    public InventoryWorkflowService(
            InventoryWorkflowRepository operations,
            MessagingService messages,
            HoldRepository holds,
            CheckoutRepository checkouts,
            CancellationRepository cancellations,
            PaymentCommandOutbox payments,
            CheckoutFactOutbox facts,
            ObjectMapper json) {
        this.operations = operations;
        this.messages = messages;
        this.holds = holds;
        this.checkouts = checkouts;
        this.cancellations = cancellations;
        this.payments = payments;
        this.facts = facts;
        this.json = json;
    }

    @Override
    public boolean supports(Message m) {
        return Set.of("hold", "checkout").contains(m.aggregateType());
    }

    boolean pendingHold(UUID owner, UUID hold) {
        return operations
                .get(hold, false)
                .filter(o -> o.owner().equals(owner) && o.kind().equals("CreateHold"))
                .isPresent();
    }

    /** Saves original intent and command in the caller's local business transaction. */
    UUID start(String kind, String key, String stream, UUID aggregate, long version, String hash, Allocation a) {
        UUID id = kind.equals("CreateHold") ? a.holdId() : UUID.randomUUID();
        operations.insert(id, a.ownerId(), kind, key, stream, aggregate, version, hash, a);
        messages.workflow(kind, id, stream, aggregate, id, id, version, hash, null, null, a);
        return id;
    }

    void finalizePurchase(CheckoutRepository.Row row, HoldResponse h, CheckoutRepository.Request request) {
        if (operations.purchase("FinalizeAllocation", row.id()).isPresent()) {
            return;
        }
        var binding = holds.binding(h.id());
        var a =
                new Allocation(
                        row.owner(),
                        h.occurrenceId(),
                        h.id(),
                        row.id(),
                        UUID.randomUUID(),
                        request.payment(),
                        h.seatIds(),
                        operations.now(),
                        row.deadline(),
                        null,
                        null,
                        null);
        start("FinalizeAllocation", null, "checkout", row.id(), binding.version(), binding.hash(), a);
        checkouts.phase(request.id(), "INVENTORY", false);
    }

    UUID cancelPurchase(
            UUID owner, UUID booking, String key, CheckoutRepository.Row row, HoldResponse h, UUID payment) {
        var old = operations.purchase("CancelAllocation", booking);
        if (old.isPresent()) {
            return old.orElseThrow().id();
        }
        var binding = holds.binding(h.id());
        var a =
                new Allocation(
                        owner,
                        h.occurrenceId(),
                        h.id(),
                        row.id(),
                        booking,
                        payment,
                        h.seatIds(),
                        operations.now(),
                        row.deadline(),
                        null,
                        null,
                        null);
        return start("CancelAllocation", key, "checkout", row.id(), binding.version(), binding.hash(), a);
    }

    @Override
    public void apply(Message m) {
        if (!m.type().equals("InventoryOperationResult") || m.payload().allocation() == null) {
            throw new Invalid("Unsupported Inventory result");
        }
        var initial =
                operations.get(m.operationId(), false).orElseThrow(() -> new Invalid("Unknown Inventory operation"));
        // Match the command path's owner -> checkout -> operation lock order.
        operations.lockOwner(initial.owner());
        CheckoutRepository.Row checkout =
                initial.command().checkoutId() == null
                        ? null
                        : checkouts.row(initial.command().checkoutId(), initial.owner(), true).orElseThrow();
        var op = operations.get(m.operationId(), true).orElseThrow();
        var p = m.payload();
        var a = p.allocation();
        var c = op.command();
        if (!op.id().equals(m.correlationId())
                || !op.stream().equals(m.aggregateType())
                || !op.aggregate().equals(m.aggregateId())
                || op.version() != p.catalogVersion()
                || !op.hash().equals(p.contentHash())) {
            throw new Invalid("Inventory result routing or Catalog mismatch");
        }
        if ("UNKNOWN".equals(p.outcome())) {
            return;
        }
        var bound =
                new Allocation(
                        a.ownerId(),
                        a.occurrenceId(),
                        a.holdId(),
                        a.checkoutId(),
                        a.bookingId(),
                        a.paymentId(),
                        a.seatIds(),
                        a.requestedAt(),
                        a.deadline(),
                        null,
                        null,
                        null);
        if (!json.writeValueAsString(c).equals(json.writeValueAsString(bound))
                || a.decidedAt() == null
                || p.outcome() == null
                || !Set.of("ACCEPTED", "REJECTED").contains(p.outcome())
                || (p.outcome().equals("REJECTED") && (p.reason() == null || p.reason().isBlank()))) {
            throw new Invalid("Inventory result purchase binding mismatch");
        }
        if (Set.of("ACCEPTED", "REJECTED").contains(op.outcome())) {
            if (!op.outcome().equals(p.outcome())
                    || !Objects.equals(op.reason(), p.reason())
                    || !op.result().equals(json.writeValueAsString(p))) {
                throw new Invalid("Contradictory Inventory outcome");
            }
            return;
        }
        boolean accepted = "ACCEPTED".equals(p.outcome());
        switch (op.kind()) {
            case "CreateHold" -> {
                if (accepted) {
                    var h = a.hold();
                    // Missing fields are malformed content (quarantine), not an NPE (endless partition retry).
                    if (h == null
                            || h.id() == null
                            || h.ownerId() == null
                            || h.occurrenceId() == null
                            || h.contentHash() == null
                            || h.createdAt() == null
                            || h.expiresAt() == null
                            || h.seatIds() == null
                            || h.seatIds().isEmpty()
                            || h.seatIds().stream().anyMatch(Objects::isNull)) {
                        throw new Invalid("Accepted hold is missing required fields");
                    }
                    if (!h.id().equals(c.holdId())
                            || !h.ownerId().equals(c.ownerId())
                            || !h.occurrenceId().equals(c.occurrenceId())
                            || !new HashSet<>(h.seatIds()).equals(new HashSet<>(c.seatIds()))
                            || h.catalogVersion() != op.version()
                            || !h.contentHash().equals(op.hash())) {
                        throw new Invalid("Invalid accepted hold");
                    }
                    holds.project(h, op.key());
                }
            }
            case "ReleaseHold" -> {
                if (accepted) {
                    holds.released(c.holdId());
                }
            }
            case "FinalizeAllocation" -> {
                var request = checkouts.request(checkout.id(), checkout.current()).orElseThrow();
                if (!"SUCCEEDED".equals(request.status())
                        || !Objects.equals(c.paymentId(), request.payment())
                        || !request.phase().equals("INVENTORY")) {
                    throw new Invalid("Finalization has no matching succeeded payment");
                }
                if (accepted) {
                    checkouts.confirm(
                            checkout,
                            holds.find(c.ownerId(), c.holdId(), false).orElseThrow(),
                            c.bookingId(),
                            a.decidedAt());
                    facts.changed(checkout.id());
                    checkouts.phase(request.id(), "DONE", false);
                } else {
                    checkouts.resolution(checkout.id(), "REFUND_REQUIRED");
                    facts.changed(checkout.id());
                    payments.startRefund(request.id());
                }
            }
            case "CancelAllocation" -> {
                if (accepted) {
                    cancellations.cancel(c.bookingId(), a.decidedAt(), op.id());
                    checkouts.resolution(checkout.id(), "CANCELLED");
                    facts.changed(checkout.id());
                    payments.startRefund(checkout.current());
                }
            }
            default -> throw new Invalid("Unknown Inventory operation kind");
        }
        operations.outcome(op.id(), p);
    }

    /** Bounded durable status queries never create another intended allocation or authorize compensation. */
    @Transactional(timeout = 10)
    public void reconcile() {
        reconcile(() -> {});
    }

    /**
     * @param onWork called once when operations are due, before the first is handled; the worker's pass span starts here
     * @see #reconcile()
     */
    @Transactional(timeout = 10)
    public void reconcile(Runnable onWork) {
        var due = operations.due();
        if (!due.isEmpty()) {
            onWork.run();
        }
        for (var id : due) {
            var op = operations.get(id, true).orElseThrow();
            if (op.queries() >= 24) {
                operations.attention(id);
                continue;
            }
            var c = op.command();
            var query =
                    new Allocation(
                            c.ownerId(),
                            c.occurrenceId(),
                            c.holdId(),
                            c.checkoutId(),
                            c.bookingId(),
                            c.paymentId(),
                            c.seatIds(),
                            c.requestedAt(),
                            c.deadline(),
                            op.id(),
                            null,
                            null);
            messages.workflow(
                    "GetInventoryOperationStatus",
                    UUID.randomUUID(),
                    op.stream(),
                    op.aggregate(),
                    op.id(),
                    op.id(),
                    op.version(),
                    op.hash(),
                    null,
                    null,
                    query);
            operations.queried(id);
        }
    }
}
