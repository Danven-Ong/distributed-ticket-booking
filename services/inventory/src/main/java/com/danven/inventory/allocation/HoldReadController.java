package com.danven.inventory.allocation;

import com.danven.inventory.messaging.MessageContracts.HoldView;

import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/** Authenticated Booking integration reads; owner is propagated by the trusted service. */
@RestController
class HoldReadController {
    private final HoldService service;

    HoldReadController(HoldService service) {
        this.service = service;
    }

    /**
     * Reads an authoritative owned hold without making any allocation.
     *
     * @param owner account propagated by authenticated Booking
     * @param id stable hold identity
     * @return Inventory lifecycle, immutable terms and asOf time
     * @throws org.springframework.web.server.ResponseStatusException 404 for missing or foreign hold
     */
    @GetMapping("/internal/v1/holds/{id}")
    HoldView get(@RequestParam UUID owner, @PathVariable UUID id) {
        return service.get(owner, id);
    }
}
