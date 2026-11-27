package com.danven.ticketbooking.booking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import com.danven.ticketbooking.integrations.inventory.InventoryServiceClient;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;

/** Customer intent acceptance is local; only Inventory can reserve seats or report a live lifecycle. */
@Service
class HoldService {
    private final HoldRepository holds;
    private final InventoryWorkflowRepository operations;
    private final InventoryWorkflowService workflows;
    private final InventoryServiceClient inventory;
    private final TransactionTemplate tx;

    HoldService(
            HoldRepository holds,
            InventoryWorkflowRepository operations,
            InventoryWorkflowService workflows,
            InventoryServiceClient inventory,
            TransactionTemplate tx) {
        this.holds = holds;
        this.operations = operations;
        this.workflows = workflows;
        this.inventory = inventory;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
    }

    /**
     * Saves original intent and command atomically; no allocation is performed here.
     *
     * @param owner authenticated account
     * @param key stable account-scoped request key
     * @param request bounded occurrence/seat request
     * @return original or newly accepted request; PENDING owns no seats
     * @throws ResponseStatusException for invalid input, binding conflict or absent readiness
     */
    public Creation create(UUID owner, String key, CreateHoldRequest request) {
        validate(key);
        if (request.seatIds().stream().distinct().count() != request.seatIds().size()) {
            throw error(HttpStatus.BAD_REQUEST, "Seat IDs must be distinct");
        }
        var seats = request.seatIds().stream().sorted(Comparator.comparing(UUID::toString)).toList();
        var id =
                tx.execute(
                        s -> {
                            holds.limitWaits();
                            operations.lockOwner(owner);
                            var known = operations.key(owner, "CreateHold", key);
                            if (known.isPresent()) {
                                var c = known.orElseThrow().command();
                                if (!c.occurrenceId().equals(request.occurrenceId()) || !c.seatIds().equals(seats)) {
                                    throw error(HttpStatus.CONFLICT, "Idempotency-Key is bound to another request");
                                }
                                return c.holdId();
                            }
                            var old = holds.findKey(owner, key);
                            if (old.isPresent()) {
                                var h = old.orElseThrow();
                                if (!h.occurrence().equals(request.occurrenceId())
                                        || !h.seats()
                                                .equals(
                                                        seats.stream()
                                                                .map(UUID::toString)
                                                                .collect(java.util.stream.Collectors.joining(",")))) {
                                    throw error(HttpStatus.CONFLICT, "Idempotency-Key is bound to another request");
                                }
                                return h.id();
                            }
                            var publication = operations.publication(request.occurrenceId());
                            if (publication == null && holds.eventStart(request.occurrenceId()).isEmpty()) {
                                throw error(HttpStatus.NOT_FOUND, "Event occurrence not found");
                            }
                            if (publication == null || !publication.status().equals("INVENTORY_READY")) {
                                throw error(HttpStatus.CONFLICT, "Inventory is not ready for this occurrence");
                            }
                            var hold = UUID.randomUUID();
                            var a =
                                    new Allocation(
                                            owner,
                                            request.occurrenceId(),
                                            hold,
                                            null,
                                            null,
                                            null,
                                            seats,
                                            operations.now(),
                                            null,
                                            null,
                                            null,
                                            null);
                            return workflows.start(
                                    "CreateHold", key, "hold", hold, publication.version(), publication.hash(), a);
                        });
        var op = operations.get(id, false);
        if (op.isPresent() && !op.orElseThrow().outcome().equals("ACCEPTED")) {
            var o = op.orElseThrow();
            var c = o.command();
            return new Creation(
                    new HoldResponse(
                            id,
                            c.occurrenceId(),
                            c.seatIds(),
                            o.outcome(),
                            c.requestedAt(),
                            null,
                            o.outcome(),
                            o.reason(),
                            null,
                            null),
                    true);
        }
        return new Creation(get(owner, id), false);
    }

    /**
     * Reads local operation state or an authoritative live lifecycle outside database locks.
     *
     * @param owner authenticated account
     * @param id original hold/request identity
     * @return owner-only state; pending/rejected reads survive Inventory downtime
     * @throws ResponseStatusException 404 for another owner/missing request, 503 for unavailable live observation
     */
    public HoldResponse get(UUID owner, UUID id) {
        var op = operations.get(id, false).filter(o -> o.owner().equals(owner));
        if (op.isPresent() && !op.orElseThrow().outcome().equals("ACCEPTED")) {
            var o = op.orElseThrow();
            var c = o.command();
            return new HoldResponse(
                    id,
                    c.occurrenceId(),
                    c.seatIds(),
                    o.outcome(),
                    c.requestedAt(),
                    null,
                    o.outcome(),
                    o.reason(),
                    null,
                    null);
        }
        if (holds.find(owner, id, false).isEmpty()) {
            throw error(HttpStatus.NOT_FOUND, "Hold not found");
        }
        var view = response(inventory.hold(owner, id));
        var release = operations.key(owner, "ReleaseHold", id.toString());
        if (release.isEmpty()) {
            return view;
        }
        var r = release.orElseThrow();
        return new HoldResponse(
                view.id(),
                view.occurrenceId(),
                view.seatIds(),
                view.status(),
                view.createdAt(),
                view.expiresAt(),
                view.creationStatus(),
                r.reason(),
                view.asOf(),
                r.outcome());
    }

    /**
     * Saves release intent and outgoing command; a replay reuses the original operation.
     *
     * @param owner authenticated account
     * @param id original hold identity
     * @return durable release progress and stable operation ID
     * @throws ResponseStatusException 404 for missing/foreign hold, 503 for unavailable first live read
     */
    public ReleaseOperationResponse release(UUID owner, UUID id) {
        if (operations.key(owner, "ReleaseHold", id.toString()).isPresent()) {
            return releaseStatus(owner, id);
        }
        var h = inventory.hold(owner, id);
        var outcome =
                tx.execute(
                        s -> {
                            holds.limitWaits();
                            operations.lockOwner(owner);
                            var known = operations.key(owner, "ReleaseHold", id.toString());
                            if (known.isPresent()) {
                                return known.orElseThrow().outcome();
                            }
                            var a =
                                    new Allocation(
                                            owner,
                                            h.occurrenceId(),
                                            id,
                                            null,
                                            null,
                                            null,
                                            h.seatIds(),
                                            operations.now(),
                                            h.expiresAt(),
                                            null,
                                            null,
                                            null);
                            workflows.start(
                                    "ReleaseHold", id.toString(), "hold", id, h.catalogVersion(), h.contentHash(), a);
                            return "PENDING";
                        });
        return releaseStatus(owner, id);
    }

    public ReleaseOperationResponse releaseStatus(UUID owner, UUID id) {
        var op =
                operations
                        .key(owner, "ReleaseHold", id.toString())
                        .orElseThrow(() -> error(HttpStatus.NOT_FOUND, "Release operation not found"));
        return new ReleaseOperationResponse(op.id(), id, op.outcome(), op.reason());
    }

    static HoldResponse response(HoldView h) {
        return new HoldResponse(
                h.id(),
                h.occurrenceId(),
                h.seatIds(),
                h.status(),
                h.createdAt(),
                h.expiresAt(),
                "ACCEPTED",
                null,
                h.asOf(),
                null);
    }

    static void validate(String key) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) {
            throw error(HttpStatus.BAD_REQUEST, "Invalid Idempotency-Key");
        }
    }

    private static ResponseStatusException error(HttpStatus status, String detail) {
        return new ResponseStatusException(status, detail);
    }

    record Creation(HoldResponse hold, boolean created) {}
}
