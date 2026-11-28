package com.danven.payment;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

/**
 * Service-authenticated, read-only financial diagnostics. Booking's payment and refund commands arrive only over
 * Kafka; the former HTTP mutation routes were retired at the financial-driver cutover, so an obsolete HTTP driver
 * cannot create financial effects.
 */
@RestController
@RequestMapping("/internal/v1")
class PaymentController {
    private final PaymentService payments;

    PaymentController(PaymentService payments) {
        this.payments = payments;
    }

    /**
     * @param client trusted integration supplied by the authentication filter
     * @param id checkout ID
     * @return current financial state and saved purchase binding; 404 if unknown
     */
    @GetMapping("/checkouts/{id}")
    PaymentView current(@RequestAttribute("integration") String client, @PathVariable UUID id) {
        return payments.current(client, id);
    }

    /**
     * @param client trusted integration
     * @param id payment ID
     * @return financial state, including historical declines; 404 if unknown
     */
    @GetMapping("/payments/{id}")
    PaymentView get(@RequestAttribute("integration") String client, @PathVariable UUID id) {
        return payments.view(client, id);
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
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Refund not found");
        }
        return result;
    }
}
