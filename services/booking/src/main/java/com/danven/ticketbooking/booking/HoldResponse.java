package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * A hold is usable only before expiresAt while ACTIVE; retrieval is an observation, not a guarantee of future
 * availability.
 *
 * @param id durable hold identity, also returned on an idempotent replay
 * @param occurrenceId performance containing all held seats
 * @param seatIds immutable membership, ordered by PostgreSQL UUID order
 * @param status ACTIVE, EXPIRED or RELEASED using database time, or CONFIRMED after permanent booking allocation
 * @param createdAt database allocation instant, after acquiring inventory locks
 * @param expiresAt exclusive deadline, at most five minutes later and no later than event start
 */
record HoldResponse(
        UUID id, UUID occurrenceId, List<UUID> seatIds, String status, Instant createdAt, Instant expiresAt) {}
