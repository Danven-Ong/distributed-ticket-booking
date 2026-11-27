package com.danven.ticketbooking.booking;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

/** Customer booking projections, assembled from one consistent database snapshot per request. */
@Service
class BookingService {
    private final BookingRepository repository;

    BookingService(BookingRepository repository) {
        this.repository = repository;
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 10)
    public BookingResponse get(UUID owner, UUID id) {
        var row =
                repository
                        .find(owner, id)
                        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Booking not found"));
        return new BookingResponse(
                row.id(),
                row.checkoutId(),
                row.holdId(),
                row.confirmedAt(),
                status(row.cancellation()),
                row.event(),
                row.amountMinor(),
                row.currency(),
                repository.seats(owner, id),
                row.cancellation());
    }

    @Transactional(readOnly = true, isolation = Isolation.REPEATABLE_READ, timeout = 10)
    public BookingResponse.Page history(UUID owner, int limit, String cursor) {
        if (limit < 1 || limit > 100) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Limit must be between 1 and 100");
        }
        var boundary = cursor == null ? null : Cursor.parse(cursor);
        var rows =
                repository.page(
                        owner,
                        limit + 1,
                        boundary == null ? null : boundary.time(),
                        boundary == null ? null : boundary.id());
        boolean more = rows.size() > limit;
        var selected = rows.subList(0, Math.min(limit, rows.size()));
        if (selected.isEmpty()) {
            return new BookingResponse.Page(List.of(), null);
        }
        var counts = repository.seatCounts(owner, selected.stream().map(BookingRepository.Header::id).toList());
        var items =
                selected.stream()
                        .map(
                                row ->
                                        new BookingResponse.Summary(
                                                row.id(),
                                                row.confirmedAt(),
                                                status(row.cancellation()),
                                                row.event(),
                                                row.amountMinor(),
                                                row.currency(),
                                                counts.getOrDefault(row.id(), 0),
                                                row.cancellation()))
                        .toList();
        var last = selected.getLast();
        return new BookingResponse.Page(items, more ? new Cursor(last.confirmedAt(), last.id()).encode() : null);
    }

    private static String status(CancellationResponse cancellation) {
        if (cancellation == null || cancellation.status().equals("REJECTED")) {
            return "CONFIRMED";
        }
        if (cancellation.status().equals("CANCELLED")) {
            return "CANCELLED";
        }
        return "CANCELLING";
    }

    /** Versioned opaque bookmark, never an authorization credential or a database snapshot. */
    private record Cursor(Instant time, UUID id) {
        String encode() {
            String value = "1|" + time + "|" + id;
            return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
        }

        static Cursor parse(String value) {
            try {
                if (value.isEmpty() || value.length() > 256) {
                    throw new IllegalArgumentException();
                }
                String[] parts =
                        new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8).split("\\|", -1);
                if (parts.length != 3 || !parts[0].equals("1")) {
                    throw new IllegalArgumentException();
                }
                var cursor = new Cursor(Instant.parse(parts[1]), UUID.fromString(parts[2]));
                // Match PostgreSQL's stored microsecond precision and a bounded timestamp range.
                if (cursor.time().isBefore(Instant.parse("0001-01-01T00:00:00Z"))
                        || cursor.time().isAfter(Instant.parse("9999-12-31T23:59:59.999999Z"))
                        || cursor.time().getNano() % 1000 != 0
                        || !cursor.encode().equals(value)) {
                    throw new IllegalArgumentException();
                }
                return cursor;
            } catch (IllegalArgumentException | DateTimeParseException e) {
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid booking cursor");
            }
        }
    }
}
