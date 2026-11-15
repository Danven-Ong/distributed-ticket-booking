package com.danven.ticketbooking.booking;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

/** Public, advisory read. Only the hold transaction can allocate a seat. */
@RestController
class SeatAvailabilityController {
    private final SeatAvailabilityRepository availability;

    SeatAvailabilityController(SeatAvailabilityRepository availability) {
        this.availability = availability;
    }

    @GetMapping("/api/v1/events/{id}/availability")
    ResponseEntity<SeatAvailabilityResponse> get(@PathVariable UUID id) {
        var snapshot =
                availability
                        .find(id)
                        .orElseThrow(
                                () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Event occurrence not found"));
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(snapshot);
    }
}
