package com.danven.inventory.allocation;

import static com.danven.inventory.messaging.MessageContracts.*;

import com.danven.inventory.messaging.*;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.ObjectMapper;

import java.util.*;

/** Inventory decisions and durable outcomes; MessagingService owns the enclosing consumer transaction. */
@Service
public class AllocationService implements MessageHandler {
    private final AllocationRepository operations;
    private final HoldRepository holds;
    private final HoldService service;
    private final MessagingService messages;
    private final ObjectMapper json;

    public AllocationService(
            AllocationRepository operations,
            HoldRepository holds,
            HoldService service,
            MessagingService messages,
            ObjectMapper json) {
        this.operations = operations;
        this.holds = holds;
        this.service = service;
        this.messages = messages;
        this.json = json;
    }

    @Override
    public boolean supports(Message message) {
        return Set.of("hold", "checkout").contains(message.aggregateType());
    }

    @Override
    public void apply(Message m) {
        var a = m.payload().allocation();
        validate(m, a);
        holds.limits();
        operations.lock(m.operationId());
        if (m.type().equals("GetInventoryOperationStatus")) {
            var known = operations.find(a.targetOperationId());
            if (known.isEmpty()) {
                reply(
                        m,
                        a.targetOperationId(),
                        new Payload(
                                m.payload().catalogVersion(),
                                m.payload().contentHash(),
                                null,
                                "UNKNOWN",
                                "OPERATION_UNKNOWN",
                                a));
                return;
            }
            if (!known.orElseThrow().owner().equals(a.ownerId())) {
                throw new Invalid("Operation owner mismatch");
            }
            reply(m, a.targetOperationId(), known.orElseThrow().result());
            return;
        }
        String binding =
                hash(
                        m.type()
                                + ":"
                                + m.payload().catalogVersion()
                                + ":"
                                + m.payload().contentHash()
                                + ":"
                                + json.writeValueAsString(a));
        var old = operations.find(m.operationId());
        if (old.isPresent()) {
            var o = old.orElseThrow();
            if (!o.kind().equals(m.type()) || !o.binding().equals(binding) || !o.owner().equals(a.ownerId())) {
                throw new Invalid("Operation binding conflict");
            }
            reply(m, m.operationId(), o.result());
            return;
        }
        String reason;
        if (!holds.active()) {
            reason = "INVENTORY_NOT_ACTIVE";
        } else {
            reason =
                    switch (m.type()) {
                        case "CreateHold" -> service.create(a, m.payload().catalogVersion(), m.payload().contentHash());
                        case "ReleaseHold" ->
                                service.release(a, m.payload().catalogVersion(), m.payload().contentHash());
                        case "FinalizeAllocation" -> finalizeAllocation(m, a);
                        case "CancelAllocation" -> cancelAllocation(m, a);
                        default -> throw new Invalid("Unsupported allocation command");
                    };
        }
        var now = holds.now();
        var h = holds.find(a.ownerId(), a.holdId()).orElse(null);
        var result =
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
                        h,
                        now);
        var p =
                new Payload(
                        m.payload().catalogVersion(),
                        m.payload().contentHash(),
                        null,
                        reason == null ? "ACCEPTED" : "REJECTED",
                        reason,
                        result);
        operations.save(m.operationId(), a.ownerId(), m.type(), binding, p);
        reply(m, m.operationId(), p);
    }

    private void reply(Message source, UUID operation, Payload p) {
        messages.workflow(
                "InventoryOperationResult",
                operation,
                source.aggregateType(),
                source.aggregateId(),
                source.correlationId(),
                source.messageId(),
                p.catalogVersion(),
                p.contentHash(),
                p.outcome(),
                p.reason(),
                p.allocation());
    }

    private String finalizeAllocation(Message m, Allocation a) {
        holds.lock(a.holdId());
        var found = holds.find(a.ownerId(), a.holdId());
        if (found.isEmpty()) {
            return "HOLD_NOT_FOUND";
        }
        var h = found.orElseThrow();
        holds.lockSeats(h.occurrenceId(), h.seatIds());
        h = holds.find(a.ownerId(), a.holdId()).orElseThrow();
        if (!binding(m, a, h)) {
            return "PURCHASE_BINDING_MISMATCH";
        }
        if (h.status().equals("CONFIRMED") && holds.purchased(a)) {
            return null;
        }
        if (!h.status().equals("ACTIVE") || !holds.owned(h) || !a.deadline().isAfter(holds.now())) {
            return "HOLD_NOT_ACTIVE";
        }
        holds.finalizeHold(a);
        return null;
    }

    private String cancelAllocation(Message m, Allocation a) {
        holds.lock(a.holdId());
        var found = holds.find(a.ownerId(), a.holdId());
        if (found.isEmpty()) {
            return "HOLD_NOT_FOUND";
        }
        var h = found.orElseThrow();
        holds.lockSeats(h.occurrenceId(), h.seatIds());
        if (!binding(m, a, h) || !holds.purchased(a)) {
            return "PURCHASE_BINDING_MISMATCH";
        }
        if (h.status().equals("CANCELLED")) {
            return null;
        }
        var catalog = holds.catalog(h.occurrenceId()).orElseThrow();
        var now = holds.now();
        if (!catalog.startsAt().isAfter(now)) {
            return "CANCELLATION_CUTOFF";
        }
        if (!h.status().equals("CONFIRMED") || !holds.bookingOwned(a, h.seatIds().size())) {
            return "ALLOCATION_CONFLICT";
        }
        holds.cancel(a, now);
        return null;
    }

    private boolean binding(Message m, Allocation a, HoldView h) {
        return a.occurrenceId().equals(h.occurrenceId())
                && new HashSet<>(a.seatIds()).equals(new HashSet<>(h.seatIds()))
                && a.deadline().equals(h.expiresAt())
                && m.payload().catalogVersion() == h.catalogVersion()
                && m.payload().contentHash().equals(h.contentHash());
    }

    private void validate(Message m, Allocation a) {
        if (!Set.of(
                        "CreateHold",
                        "ReleaseHold",
                        "FinalizeAllocation",
                        "CancelAllocation",
                        "GetInventoryOperationStatus")
                .contains(m.type())) {
            throw new Invalid("Unsupported allocation command");
        }
        if (a == null
                || a.ownerId() == null
                || a.occurrenceId() == null
                || a.holdId() == null
                || a.requestedAt() == null
                || a.seatIds() == null
                || a.seatIds().stream().anyMatch(Objects::isNull)) {
            throw new Invalid("Invalid allocation binding");
        }
        boolean purchase = Set.of("FinalizeAllocation", "CancelAllocation").contains(m.type());
        if ((purchase && !m.aggregateType().equals("checkout"))
                || (Set.of("CreateHold", "ReleaseHold").contains(m.type()) && !m.aggregateType().equals("hold"))) {
            throw new Invalid("Allocation command stream mismatch");
        }
        if (purchase
                && (a.checkoutId() == null || a.bookingId() == null || a.paymentId() == null || a.deadline() == null)) {
            throw new Invalid("Missing purchase binding");
        }
        if (!m.aggregateId().equals("hold".equals(m.aggregateType()) ? a.holdId() : a.checkoutId())) {
            throw new Invalid("Allocation routing mismatch");
        }
        if (m.type().equals("GetInventoryOperationStatus") && a.targetOperationId() == null) {
            throw new Invalid("Missing target operation");
        }
    }

    /**
     * @return durable outcome for an authenticated owner; an absent outcome is not rejection.
     */
    @Transactional(readOnly = true, timeout = 10)
    public Payload get(UUID owner, UUID operation) {
        return operations
                .find(operation)
                .filter(o -> o.owner().equals(owner))
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Operation not found"))
                .result();
    }
}
