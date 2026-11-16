package com.danven.ticketbooking.catalog;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.net.URI;
import java.util.UUID;

/** Operator-only publication surface; customer session authentication cannot access it. */
@RestController
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
@RequestMapping("/internal/v1/catalog/publications")
class CatalogPublicationController {
    private final CatalogService publications;

    CatalogPublicationController(CatalogService publications) {
        this.publications = publications;
    }

    /**
     * @param id occurrence to freeze
     * @return 202 publication or replay with a stable readiness Location
     */
    @PostMapping("/{id}")
    ResponseEntity<CatalogService.Status> publish(@PathVariable UUID id) {
        return ResponseEntity.accepted()
                .location(URI.create("/internal/v1/catalog/publications/" + id))
                .header("Cache-Control", "no-store")
                .body(publications.publish(id));
    }

    /**
     * @param id occurrence
     * @return durable readiness observation, 404 if unpublished
     */
    @GetMapping("/{id}")
    ResponseEntity<CatalogService.Status> get(@PathVariable UUID id) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(publications.status(id));
    }
}
