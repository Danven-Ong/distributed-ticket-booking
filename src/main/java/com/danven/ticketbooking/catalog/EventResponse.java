package com.danven.ticketbooking.catalog;

import java.time.Instant;
import java.util.UUID;

/**
 * Metadata for one performance. Multiple occurrences may share a title or venue.
 *
 * @param id stable identifier for this occurrence
 * @param title display name of the event
 * @param venue display name of the performance location
 * @param startsAt start instant serialized in UTC; clients may display it in their local zone
 * @param currency currency used by this occurrence's seat prices; currently SGD
 */
public record EventResponse(UUID id, String title, String venue, Instant startsAt, String currency) {}
