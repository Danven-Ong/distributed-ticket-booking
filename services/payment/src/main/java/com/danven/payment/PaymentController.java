package com.danven.payment;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;

import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.UUID;

/** Versioned, service-authenticated financial API; no customer sessions or inventory access. */
@RestController
@RequestMapping("/internal/v1")
class PaymentController {
    private final PaymentService payments;

    PaymentController(PaymentService payments) {
        this.payments = payments;
    }

    /**
     * @param client trusted integration supplied by the authentication filter
     * @param id external checkout identity
     * @param key durable booking command ID
     * @param input saved purchase terms and declined predecessor, if any
     * @return 201 new payment or 200 saved/converged payment
     */
    @PostMapping("/checkouts/{id}/attempts")
    ResponseEntity<PaymentView> create(
            @RequestAttribute("integration") String client,
            @PathVariable UUID id,
            @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody PaymentService.AttemptInput input) {
        var result = payments.create(client, id, key, input);
        return ResponseEntity.status(result.created() ? 201 : 200)
                .location(URI.create("/internal/v1/payments/" + result.payment().paymentId()))
                .body(result.payment());
    }

    /**
     * @param client trusted integration
     * @param id checkout ID
     * @return current financial state
     */
    @GetMapping("/checkouts/{id}")
    PaymentView current(@RequestAttribute("integration") String client, @PathVariable UUID id) {
        return payments.current(client, id);
    }

    /**
     * @param client trusted integration
     * @param id payment ID
     * @return financial state, including historical declines
     */
    @GetMapping("/payments/{id}")
    PaymentView get(@RequestAttribute("integration") String client, @PathVariable UUID id) {
        return payments.view(client, id);
    }

    /**
     * @param client trusted integration
     * @param id payment to refund
     * @param key durable compensation command ID
     * @param input binding to the booking checkout
     * @return 202 new refund work or 200 existing work, without waiting for provider HTTP
     */
    @PostMapping("/payments/{id}/refunds")
    ResponseEntity<PaymentView> refund(
            @RequestAttribute("integration") String client,
            @PathVariable UUID id,
            @RequestHeader("Idempotency-Key") String key,
            @Valid @RequestBody RefundInput input) {
        var result = payments.refund(client, id, input.checkoutId(), key);
        return ResponseEntity.status(result.created() ? 202 : 200)
                .location(URI.create("/internal/v1/payments/" + id + "/refund"))
                .body(result.payment());
    }

    /**
     * @param client trusted integration
     * @param id payment ID
     * @return durable full-refund status; 404 if none exists
     */
    @GetMapping("/payments/{id}/refund")
    PaymentView refund(@RequestAttribute("integration") String client, @PathVariable UUID id) {
        var result = payments.view(client, id);
        if (result.refundId() == null) {
            throw new org.springframework.web.server.ResponseStatusException(HttpStatus.NOT_FOUND, "Refund not found");
        }
        return result;
    }

    record RefundInput(@NotNull UUID checkoutId) {}
}
