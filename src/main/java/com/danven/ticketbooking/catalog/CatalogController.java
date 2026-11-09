package com.danven.ticketbooking.catalog;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.UUID;

/** Public, read-only catalog endpoints. Seat allocation belongs to the booking workflow. */
@RestController
@RequestMapping("/api/v1/events")
class CatalogController {
    private final CatalogRepository catalog;

    CatalogController(CatalogRepository catalog) {
        this.catalog = catalog;
    }

    /**
     * Lists performances ordered by start instant, then ID, using bounded offset pagination.
     * Does not check availability or create reservations. Invalid pagination returns HTTP 400.
     *
     * @param limit maximum records to return, from 1 to 100; defaults to 20
     * @param offset records to skip, from 0 to 10000; defaults to 0
     * @return a possibly empty page of performances, including past performances
     */
    @GetMapping
    List<EventResponse> events(
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int limit,
            @RequestParam(defaultValue = "0") @Min(0) @Max(10000) int offset) {
        return catalog.findEvents(limit, offset);
    }

    /**
     * Retrieves one performance, rather than a series of performances sharing a title.
     *
     * @param id the occurrence's UUID; malformed UUIDs result in HTTP 400
     * @return event metadata, with its start instant represented in UTC
     * @throws ResponseStatusException HTTP 404 if the occurrence does not exist
     */
    @GetMapping("/{id}")
    EventResponse event(@PathVariable UUID id) {
        return catalog.findEvent(id).orElseThrow(() ->
                new ResponseStatusException(HttpStatus.NOT_FOUND, "Event occurrence not found"));
    }

    /**
     * Returns seat definitions and prices, not current reservation availability.
     * Labels are ordered lexicographically (for example, A1, A10, A2).
     * Does not reserve seats or create a hold.
     *
     * @param id the occurrence's UUID; malformed UUIDs result in HTTP 400
     * @return seats priced in SGD cents; empty if no seats are defined
     * @throws ResponseStatusException HTTP 404 if the occurrence does not exist
     */
    @GetMapping("/{id}/seats")
    List<SeatResponse> seats(@PathVariable UUID id) {
        event(id); // An absent event is different from an existing event with no seats.
        return catalog.findSeats(id);
    }
}
