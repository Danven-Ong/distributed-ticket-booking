package com.danven.ticketbooking.booking;

import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.util.List;
import java.util.UUID;

/**
 * Assigned seats for one performance; identity comes exclusively from the session.
 * @param occurrenceId event occurrence, rather than an event series
 * @param seatIds one to six distinct seat IDs; input order has no business meaning
 */
record CreateHoldRequest(@NotNull UUID occurrenceId,
                         @NotNull @Size(min = 1, max = 6) List<@NotNull UUID> seatIds) {}
