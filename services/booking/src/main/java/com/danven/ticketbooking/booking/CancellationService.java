package com.danven.ticketbooking.booking;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

/** Saves cancellation intent; Inventory decides cutoff and current allocation release. */
@Service
class CancellationService {
    private final CancellationRepository repository;
    private final CheckoutRepository checkouts;
    private final HoldRepository holds;
    private final BookingRepository bookings;
    private final InventoryWorkflowRepository operations;
    private final InventoryWorkflowService workflows;

    CancellationService(
            CancellationRepository repository,
            CheckoutRepository checkouts,
            HoldRepository holds,
            BookingRepository bookings,
            InventoryWorkflowRepository operations,
            InventoryWorkflowService workflows) {
        this.repository = repository;
        this.checkouts = checkouts;
        this.holds = holds;
        this.bookings = bookings;
        this.operations = operations;
        this.workflows = workflows;
    }

    @Transactional(timeout = 10)
    public Result cancel(UUID owner, UUID booking, String key) {
        HoldService.validate(key);
        holds.limitWaits();
        operations.lockOwner(owner);
        var header =
                bookings.find(owner, booking)
                        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Booking not found"));
        var known = operations.key(owner, "CancelAllocation", key);
        if (known.isPresent() && !booking.equals(known.orElseThrow().command().bookingId())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency-Key is bound to another request");
        }
        var legacy = repository.binding(owner, key);
        if (legacy.isPresent() && !booking.equals(legacy.orElseThrow())) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Idempotency-Key is bound to another request");
        }
        if (header.cancellation() != null && header.cancellation().status().equals("CANCELLED")) {
            repository.bindIntent(owner, key, booking);
            return new Result(header.cancellation(), false);
        }
        var checkout = checkouts.row(header.checkoutId(), owner, true).orElseThrow();
        var old = operations.purchase("CancelAllocation", booking);
        if (old.isPresent()) {
            var op = old.orElseThrow();
            repository.bindIntent(owner, key, booking);
            return new Result(pending(op.id(), booking, checkout, op.outcome(), op.reason()), false);
        }
        if (!checkout.resolution().equals("CONFIRMED")) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Booking is not eligible for cancellation");
        }
        var request = checkouts.request(checkout.id(), checkout.current()).orElseThrow();
        if (!request.phase().equals("DONE") || !"SUCCEEDED".equals(request.status()) || request.payment() == null) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Payment is not eligible for cancellation");
        }
        var hold = holds.find(owner, header.holdId(), false).orElseThrow();
        UUID id = workflows.cancelPurchase(owner, booking, key, checkout, hold, request.payment());
        repository.bindIntent(owner, key, booking);
        return new Result(pending(id, booking, checkout, "PENDING", null), true);
    }

    private CancellationResponse pending(
            UUID id, UUID booking, CheckoutRepository.Row checkout, String outcome, String reason) {
        return new CancellationResponse(
                id,
                booking,
                null,
                outcome.equals("PENDING") ? "CANCELLING" : outcome,
                new CancellationResponse.Refund(
                        "NOT_REQUESTED",
                        checkout.amount(),
                        checkout.currency(),
                        null,
                        outcome.equals("ACTION_REQUIRED")),
                reason);
    }

    record Result(CancellationResponse cancellation, boolean created) {}
}
