package com.danven.inventory.allocation;

import com.danven.inventory.messaging.MessageContracts.Payload;

import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/** Protected durable operation outcomes for diagnostics and explicit reconciliation. */
@RestController
class InventoryOperationReadController {
    private final AllocationService service;

    InventoryOperationReadController(AllocationService service) {
        this.service = service;
    }

    /**
     * Reads the saved decision; absence never establishes business failure.
     *
     * @param owner account propagated by authenticated Booking
     * @param id stable business operation identity
     * @return original durable decision and its observation
     * @throws org.springframework.web.server.ResponseStatusException 404 for missing or foreign operation
     */
    @GetMapping("/internal/v1/operations/{id}")
    Payload get(@RequestParam UUID owner, @PathVariable UUID id) {
        return service.get(owner, id);
    }
}
