package com.danven.ticketbooking.booking;

import com.danven.ticketbooking.integrations.inventory.InventoryServiceClient;

import org.springframework.stereotype.Service;

import java.util.*;

/** Delegates live occupancy to its owner; no Booking allocation table is consulted. */
@Service
class SeatAvailabilityService {
    private final InventoryServiceClient inventory;

    SeatAvailabilityService(InventoryServiceClient inventory) {
        this.inventory = inventory;
    }

    Optional<SeatAvailabilityResponse> find(UUID id) {
        var node = inventory.availability(id);
        var seats = new ArrayList<SeatAvailabilityResponse.Seat>();
        for (var seat : node.path("seats")) {
            seats.add(
                    new SeatAvailabilityResponse.Seat(
                            UUID.fromString(seat.path("seatId").asText()),
                            SeatAvailabilityResponse.Status.valueOf(seat.path("status").asText())));
        }
        return Optional.of(
                new SeatAvailabilityResponse(
                        id,
                        java.time.Instant.parse(node.path("startsAt").asText()),
                        java.time.Instant.parse(node.path("asOf").asText()),
                        seats));
    }
}
