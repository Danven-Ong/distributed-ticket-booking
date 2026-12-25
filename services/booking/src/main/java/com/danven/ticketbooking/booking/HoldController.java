package com.danven.ticketbooking.booking;

import com.danven.messaging.telemetry.MessageTracing;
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
    private final MessageTracing tracing;

    HoldController(HoldService holds, MessageTracing tracing) {
        this.holds = holds;
        this.tracing = tracing;
    }

    /**
     * Saves a durable hold request. Inventory later allocates every requested seat or rejects the request.
     *
     * @param account trusted session principal; no client-supplied ownership is used
     * @param key owner-scoped key, 1–128 ASCII letters, digits or . _ : -
     * @param request one to six distinct seats from one performance
     * @return 202 while pending, otherwise 200 with the stable Location and observed outcome
     * @throws org.springframework.web.server.ResponseStatusException for invalid input (400), unknown inventory (404),
     *     or conflict (409)
     */
    @PostMapping
    ResponseEntity<HoldResponse> create(
            @AuthenticationPrincipal AuthenticatedAccount account,
            @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody CreateHoldRequest request) {
        var result = holds.create(account.id(), key, request);
        tracing.tagCurrent(java.util.Map.of("hold.id", result.hold().id().toString()));
        return ResponseEntity.status(result.hold().creationStatus().equals("PENDING") ? 202 : 200)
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
     * @param account trusted session principal
     * @param id original hold identity
     * @return saved release progress without an Inventory network call
     * @throws org.springframework.web.server.ResponseStatusException 404 for missing or foreign release
     */
    @GetMapping("/{id}/release")
    ResponseEntity<ReleaseOperationResponse> releaseStatus(
            @AuthenticationPrincipal AuthenticatedAccount account, @PathVariable UUID id) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(holds.releaseStatus(account.id(), id));
    }

    /**
     * @param account trusted session principal
     * @param id original hold identity
     * @return 202 and the durable release polling Location; no replacement allocation can be released
     * @throws org.springframework.web.server.ResponseStatusException 404 for ownership, 503 for first read failure
     */
    @DeleteMapping("/{id}")
    ResponseEntity<ReleaseOperationResponse> release(
            @AuthenticationPrincipal AuthenticatedAccount account, @PathVariable UUID id) {
        return ResponseEntity.accepted()
                .location(URI.create("/api/v1/holds/" + id + "/release"))
                .header("Cache-Control", "no-store")
                .body(holds.release(account.id(), id));
    }
}
