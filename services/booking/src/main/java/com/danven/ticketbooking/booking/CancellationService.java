package com.danven.ticketbooking.booking;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

/** One short transaction commits cancellation, inventory release and the durable refund command. */
@Service
class CancellationService {
    private final CancellationRepository repository;
    private final CheckoutRepository checkouts;
    private final HoldRepository holds;
    private final BookingRepository bookings;

    CancellationService(
            CancellationRepository repository,
            CheckoutRepository checkouts,
            HoldRepository holds,
            BookingRepository bookings) {
        this.repository = repository;
        this.checkouts = checkouts;
        this.holds = holds;
        this.bookings = bookings;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public Result cancel(UUID owner, UUID booking, String key) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid Idempotency-Key");
        }
        holds.limitWaits();
        checkouts.lockAccount(owner);
        var header =
                bookings.find(owner, booking)
                        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Booking not found"));
        var known = repository.binding(owner, key);
        if (known.isPresent() && !known.get().equals(booking)) {
            throw conflict("Idempotency-Key is bound to another request");
        }
        // Same lock order as confirmation: checkout, hold, inventory sorted by immutable seat key.
        var checkout = checkouts.row(header.checkoutId(), owner, true).orElseThrow();
        var current = bookings.find(owner, booking).orElseThrow();
        if (current.cancellation() != null) {
            repository.bind(owner, key, booking);
            return new Result(current.cancellation(), false);
        }
        var hold = holds.find(owner, header.holdId(), true).orElseThrow();
        if (holds.lockSeats(hold.occurrenceId(), hold.seatIds()).size() != hold.seatIds().size()) {
            throw conflict("Booking allocation is inconsistent");
        }
        var now = holds.now(); // Fresh database time after all lock waits; equality is ineligible.
        var start = holds.eventStart(hold.occurrenceId()).orElseThrow();
        if (!start.isAfter(now)) {
            throw conflict("Cancellation cutoff has passed");
        }
        var request = checkouts.request(checkout.id(), checkout.current()).orElseThrow();
        if (!checkout.resolution().equals("CONFIRMED")
                || !request.phase().equals("DONE")
                || !"SUCCEEDED".equals(request.status())
                || request.payment() == null
                || !repository.allocated(booking, hold.seatIds().size())) {
            throw conflict("Booking is not eligible for cancellation");
        }
        repository.cancel(booking, now);
        if (repository.release(booking) != hold.seatIds().size()) {
            throw conflict("Booking allocation is inconsistent");
        }
        checkouts.resolution(checkout.id(), "CANCELLED");
        checkouts.refund(request.id());
        repository.bind(owner, key, booking);
        return new Result(bookings.find(owner, booking).orElseThrow().cancellation(), true);
    }

    private static ResponseStatusException conflict(String message) {
        return new ResponseStatusException(HttpStatus.CONFLICT, message);
    }

    record Result(CancellationResponse cancellation, boolean created) {}
}
