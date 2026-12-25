package com.danven.ticketbooking.availability;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Public occupancy snapshot; contains no allocation or customer identities. */
record SeatAvailabilityResponse(UUID occurrenceId, Instant startsAt, Instant asOf, List<Seat> seats) {
    record Seat(UUID id, Status status) {}

    enum Status {
        AVAILABLE,
        HELD,
        BOOKED
    }
}
