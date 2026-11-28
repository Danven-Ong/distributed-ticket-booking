package com.danven.inventory.allocation;

import org.springframework.web.bind.annotation.*;

import java.util.UUID;

/** Protected committed availability snapshots; contains no owner identities. */
@RestController
class SeatAvailabilityReadController {
    private final SeatAvailabilityService service;

    SeatAvailabilityReadController(SeatAvailabilityService service) {
        this.service = service;
    }

    /**
     * Reads one committed public occupancy snapshot.
     *
     * @param id installed performance identity
     * @return seat statuses and one Inventory database observation time
     * @throws org.springframework.web.server.ResponseStatusException 404 for uninstalled occurrence
     */
    @GetMapping("/internal/v1/events/{id}/availability")
    SeatAvailabilityRepository.Snapshot get(@PathVariable UUID id) {
        return service.get(id);
    }
}
