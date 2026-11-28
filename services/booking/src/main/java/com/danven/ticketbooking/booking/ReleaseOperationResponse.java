package com.danven.ticketbooking.booking;

import java.util.UUID;

/**
 * Durable release progress remains readable without a live Inventory call.
 *
 * @param id stable release operation identity
 * @param holdId original owned hold
 * @param status PENDING, ACCEPTED, REJECTED or ACTION_REQUIRED
 * @param reason rejection/attention code, otherwise null
 */
record ReleaseOperationResponse(UUID id, UUID holdId, String status, String reason) {}
