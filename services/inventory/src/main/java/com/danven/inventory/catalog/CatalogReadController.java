package com.danven.inventory.catalog;

import org.springframework.http.*;
import org.springframework.web.bind.annotation.*;

import java.util.*;

/** Authenticated inspection of installed version/hash, without access to Booking's store. */
@RestController
@RequestMapping("/internal/v1/catalog")
class CatalogReadController {
    private final CatalogService catalog;

    CatalogReadController(CatalogService catalog) {
        this.catalog = catalog;
    }

    /**
     * @param id occurrence
     * @return locally installed facts and installation time; 404 if absent
     */
    @GetMapping("/{id}")
    ResponseEntity<Map<String, Object>> get(@PathVariable UUID id) {
        return ResponseEntity.ok().header("Cache-Control", "no-store").body(catalog.get(id));
    }
}
