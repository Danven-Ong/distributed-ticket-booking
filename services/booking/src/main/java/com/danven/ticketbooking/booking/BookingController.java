package com.danven.ticketbooking.booking;

import com.danven.messaging.telemetry.MessageTracing;
import com.danven.ticketbooking.auth.AuthenticatedAccount;

import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/** Authenticated owner-only purchase reads and whole-booking cancellation. */
@RestController
@RequestMapping("/api/v1/bookings")
class BookingController {
    private final BookingService bookings;
    private final CancellationService cancellations;
    private final MessageTracing tracing;

    BookingController(BookingService bookings, CancellationService cancellations, MessageTracing tracing) {
        this.cancellations = cancellations;
        this.tracing = tracing;
        this.bookings = bookings;
    }

    @PostMapping("/{id}/cancellation")
    ResponseEntity<CancellationResponse> cancel(
            @AuthenticationPrincipal AuthenticatedAccount account,
            @PathVariable UUID id,
            @RequestHeader("Idempotency-Key") String key) {
        var result = cancellations.cancel(account.id(), id, key);
        tracing.tagCurrent(java.util.Map.of("booking.id", id.toString()));
        return ResponseEntity.status(result.created() ? 202 : 200)
                .location(java.net.URI.create("/api/v1/bookings/" + id))
                .header("Cache-Control", "no-store")
                .body(result.cancellation());
    }

    /** Missing and other owners' bookings both return 404. */
    @GetMapping("/{id}")
    ResponseEntity<BookingResponse> get(@AuthenticationPrincipal AuthenticatedAccount account, @PathVariable UUID id) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(bookings.get(account.id(), id));
    }

    /** Newest confirmations first, ordered by timestamp then UUID; null nextCursor means the end. */
    @GetMapping
    ResponseEntity<BookingResponse.Page> history(
            @AuthenticationPrincipal AuthenticatedAccount account,
            @RequestParam(defaultValue = "20") int limit,
            @RequestParam(required = false) String cursor) {
        return ResponseEntity.ok()
                .header("Cache-Control", "no-store")
                .body(bookings.history(account.id(), limit, cursor));
    }
}
