package com.danven.ticketbooking.booking;

import java.time.Instant;
import java.util.*;

/**
 * A pending request owns no seats. Lifecycle is authoritative only at the returned Inventory observation time.
 *
 * @param id stable hold/request identity and polling URL key
 * @param occurrenceId requested performance
 * @param seatIds immutable requested membership
 * @param status operation state before acceptance, otherwise observed Inventory lifecycle
 * @param createdAt request time while pending, allocation time after acceptance
 * @param expiresAt exclusive Inventory deadline, null until accepted
 * @param creationStatus PENDING, ACCEPTED, REJECTED or ACTION_REQUIRED
 * @param reason optional creation/release rejection or attention code
 * @param asOf Inventory observation time, null for local operation-only responses
 * @param releaseStatus optional durable release outcome
 */
record HoldResponse(
        UUID id,
        UUID occurrenceId,
        List<UUID> seatIds,
        String status,
        Instant createdAt,
        Instant expiresAt,
        String creationStatus,
        String reason,
        Instant asOf,
        String releaseStatus) {
    HoldResponse(UUID id, UUID occurrenceId, List<UUID> seats, String status, Instant createdAt, Instant expiry) {
        this(id, occurrenceId, seats, status, createdAt, expiry, "ACCEPTED", null, null, null);
    }
}
