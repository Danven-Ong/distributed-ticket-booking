package com.danven.ticketbooking.booking;

import com.danven.ticketbooking.auth.AuthenticatedAccount;

import jakarta.validation.Valid;

import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.UUID;

/** Owner-scoped holds. Authentication and CSRF protection are supplied by Spring Security. */
@RestController
@RequestMapping("/api/v1/holds")
class HoldController {
    private final HoldService holds;

    HoldController(HoldService holds) {
        this.holds = holds;
    }

    /**
     * Atomically holds every requested seat, or changes none. Replays return the original hold's current state.
     *
     * @param account trusted session principal; no client-supplied ownership is used
     * @param key owner-scoped key, 1–128 ASCII letters, digits or . _ : -
     * @param request one to six distinct seats from one performance
     * @return 201 for a new hold, 200 for replay, with its stable Location
     * @throws org.springframework.web.server.ResponseStatusException for invalid input (400), unknown inventory (404),
     *     or conflict (409)
     */
    @PostMapping
    ResponseEntity<HoldResponse> create(
            @AuthenticationPrincipal AuthenticatedAccount account,
            @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody CreateHoldRequest request) {
        var result = holds.create(account.id(), key, request);
        return ResponseEntity.status(result.created() ? 201 : 200)
                .location(URI.create("/api/v1/holds/" + result.hold().id()))
                .header("Cache-Control", "no-store")
                .body(result.hold());
    }

    /**
     * Reads an owned hold, including its terminal state; it does not extend the deadline.
     *
     * @param account trusted owner identity
     * @param id hold UUID
     * @return hold membership and status evaluated using database time
     * @throws org.springframework.web.server.ResponseStatusException 404 for missing or another owner's hold
     */
    @GetMapping("/{id}")
    ResponseEntity<HoldResponse> get(@AuthenticationPrincipal AuthenticatedAccount account, @PathVariable UUID id) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(holds.get(account.id(), id));
    }

    /**
     * Releases an owned active hold. Repeated release and release after expiry are harmless; confirmed holds cannot be
     * released.
     *
     * @param account trusted owner identity
     * @param id hold UUID
     * @return 204 once release is committed, without modifying replacement ownership
     * @throws org.springframework.web.server.ResponseStatusException 404 for missing or another owner's hold, 409 for
     *     confirmed booking
     */
    @DeleteMapping("/{id}")
    ResponseEntity<Void> release(@AuthenticationPrincipal AuthenticatedAccount account, @PathVariable UUID id) {
        holds.release(account.id(), id);
        return ResponseEntity.noContent().header("Cache-Control", "no-store").build();
    }
}
