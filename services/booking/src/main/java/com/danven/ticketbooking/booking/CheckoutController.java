package com.danven.ticketbooking.booking;

import com.danven.messaging.telemetry.MessageTracing;
import com.danven.ticketbooking.auth.AuthenticatedAccount;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.UUID;

/** Owner-only checkout API. Payment submission is asynchronous and never extends a hold. */
@RestController
@RequestMapping("/api/v1/checkouts")
class CheckoutController {
    private final CheckoutService checkouts;
    private final MessageTracing tracing;

    CheckoutController(CheckoutService checkouts, MessageTracing tracing) {
        this.checkouts = checkouts;
        this.tracing = tracing;
    }

    /**
     * @param account trusted session owner
     * @param key account-scoped retry key
     * @param request hold identity; client totals/owners are never trusted
     * @return 201 new or 200 replay/convergence, with saved terms and current state
     * @throws org.springframework.web.server.ResponseStatusException 400 invalid key, 404 ownership, 409 inactive
     *     hold/key mismatch
     */
    @PostMapping
    ResponseEntity<CheckoutResponse> create(
            @AuthenticationPrincipal AuthenticatedAccount account,
            @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody Create request) {
        var result = checkouts.create(account.id(), key, request.holdId());
        tracing.tagCurrent(java.util.Map.of(
                "checkout.id", result.checkout().id().toString(), "hold.id", request.holdId().toString()));
        return ResponseEntity.status(result.created() ? 201 : 200)
                .location(URI.create("/api/v1/checkouts/" + result.checkout().id()))
                .header("Cache-Control", "no-store")
                .body(result.checkout());
    }

    /**
     * @param account trusted owner
     * @param id checkout identity
     * @return current state, including unresolved expired payments
     */
    @GetMapping("/{id}")
    ResponseEntity<CheckoutResponse> get(@AuthenticationPrincipal AuthenticatedAccount account, @PathVariable UUID id) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(checkouts.get(account.id(), id));
    }

    /**
     * @param account trusted owner
     * @param id checkout identity
     * @param key retry-request identity, bound to checkout and declined predecessor
     * @param request explicitly observed declined predecessor
     * @return 202 new durable handoff or 200 original successor request; payment assigns its own ID asynchronously
     * @throws org.springframework.web.server.ResponseStatusException 409 unresolved predecessor, inactive hold or key
     *     mismatch
     */
    @PostMapping("/{id}/payment-attempts")
    ResponseEntity<CheckoutResponse.PaymentRequest> retry(
            @AuthenticationPrincipal AuthenticatedAccount account,
            @PathVariable UUID id,
            @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody Retry request) {
        var result = checkouts.retry(account.id(), id, request.previousPaymentId(), key);
        tracing.tagCurrent(java.util.Map.of(
                "checkout.id", id.toString(), "payment.previous_id", request.previousPaymentId().toString()));
        return ResponseEntity.status(result.created() ? 202 : 200)
                .location(URI.create("/api/v1/checkouts/" + id + "/payment-attempt-requests/" + result.request().id()))
                .header("Cache-Control", "no-store")
                .body(result.request());
    }

    /**
     * @param account trusted owner
     * @param id checkout identity
     * @param attempt booking request identity
     * @return saved handoff and payment observation
     */
    @GetMapping("/{id}/payment-attempt-requests/{attempt}")
    ResponseEntity<CheckoutResponse.PaymentRequest> attempt(
            @AuthenticationPrincipal AuthenticatedAccount account, @PathVariable UUID id, @PathVariable UUID attempt) {
        return ResponseEntity.ok()
                .header("Cache-Control", "no-store")
                .body(checkouts.request(account.id(), id, attempt));
    }

    record Create(@NotNull UUID holdId) {}

    record Retry(@NotNull UUID previousPaymentId) {}
}
