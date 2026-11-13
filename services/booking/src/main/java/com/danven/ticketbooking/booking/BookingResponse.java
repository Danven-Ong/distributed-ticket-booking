package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Confirmed purchase terms; event metadata and seat labels reflect the current catalog. */
public record BookingResponse(
        UUID id,
        UUID checkoutId,
        UUID holdId,
        Instant confirmedAt,
        String status,
        Event event,
        long amountMinor,
        String currency,
        List<Seat> seats) {
    public record Event(UUID id, String title, String venue, Instant startsAt) {}

    public record Seat(UUID seatId, String label, long priceMinor) {}

    public record Summary(
            UUID id,
            Instant confirmedAt,
            String status,
            Event event,
            long amountMinor,
            String currency,
            int seatCount) {}

    public record Page(List<Summary> items, String nextCursor) {}
}
