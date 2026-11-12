package com.danven.ticketbooking.catalog;

import java.util.UUID;

/**
 * A seat definition, independent of any current hold or confirmed allocation.
 *
 * @param id seat identifier scoped to the occurrence in the request path
 * @param label human-readable seat label, unique within that occurrence
 * @param priceMinor price in SGD cents; 10000 means S$100.00
 */
public record SeatResponse(UUID id, String label, long priceMinor) {}
