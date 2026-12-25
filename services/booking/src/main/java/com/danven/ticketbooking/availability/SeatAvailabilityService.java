package com.danven.ticketbooking.availability;

import com.danven.ticketbooking.integrations.inventory.InventoryServiceClient;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.stereotype.Service;

import java.util.*;

/** Occupancy from its owner, Inventory, briefly reused when the cache is on; no Booking allocation table is consulted. */
@Service
class SeatAvailabilityService {
    private final InventoryServiceClient inventory;
    private final SeatAvailabilityCache cache;

    SeatAvailabilityService(InventoryServiceClient inventory, ObjectProvider<SeatAvailabilityCache> cache) {
        this.inventory = inventory;
        this.cache = cache.getIfAvailable();
    }

    Optional<SeatAvailabilityResponse> find(UUID id) {
        return Optional.of(cache == null ? live(id) : cache.get(id, () -> live(id)));
    }

    private SeatAvailabilityResponse live(UUID id) {
        var node = inventory.availability(id);
        var seats = new ArrayList<SeatAvailabilityResponse.Seat>();
        for (var seat : node.path("seats")) {
            seats.add(
                    new SeatAvailabilityResponse.Seat(
                            UUID.fromString(seat.path("seatId").asText()),
                            SeatAvailabilityResponse.Status.valueOf(seat.path("status").asText())));
        }
        return new SeatAvailabilityResponse(
                id,
                java.time.Instant.parse(node.path("startsAt").asText()),
                java.time.Instant.parse(node.path("asOf").asText()),
                seats);
    }
}
