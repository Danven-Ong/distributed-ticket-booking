package com.danven.inventory.allocation;

import static com.danven.inventory.messaging.MessageContracts.*;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.time.*;
import java.util.*;

/** Hold business decisions use fresh Inventory database time after sorted seat locks. */
@Service
public class HoldService {
    private final HoldRepository holds;

    public HoldService(HoldRepository holds) {
        this.holds = holds;
    }

    /**
     * @return null on success, otherwise a durable business rejection code.
     */
    public String create(Allocation a, long version, String hash) {
        if (!holds.active()) {
            return "INVENTORY_NOT_ACTIVE";
        }
        var catalog = holds.catalog(a.occurrenceId());
        if (catalog.isEmpty()) {
            return "CATALOG_NOT_READY";
        }
        var c = catalog.orElseThrow();
        if (c.version() != version || !holds.catalogHash(a.occurrenceId()).equals(hash)) {
            return "CATALOG_BINDING_MISMATCH";
        }
        if (a.seatIds() == null
                || a.seatIds().isEmpty()
                || a.seatIds().size() > 6
                || new HashSet<>(a.seatIds()).size() != a.seatIds().size()) {
            return "INVALID_SEATS";
        }
        if (a.seatIds().stream().anyMatch(id -> c.seats().stream().noneMatch(s -> s.id().equals(id)))) {
            return "SEAT_NOT_FOUND";
        }

        if (holds.lockSeats(a.occurrenceId(), a.seatIds()).size() != a.seatIds().size()) {
            return "SEAT_NOT_FOUND";
        }
        var now = holds.now();
        if (a.requestedAt().isAfter(now.plusSeconds(2))) {
            return "CLOCK_SKEW";
        }
        if (now.plusSeconds(2).isAfter(a.requestedAt().plusSeconds(30))) {
            return "COMMAND_TOO_OLD";
        }
        if (!c.startsAt().isAfter(now)) {
            return "EVENT_STARTED";
        }
        if (holds.occupied(a.occurrenceId(), a.seatIds(), now)) {
            return "SEATS_UNAVAILABLE";
        }
        var expiry = Collections.min(List.of(now.plusSeconds(300), a.requestedAt().plusSeconds(298), c.startsAt()));
        if (!expiry.isAfter(now)) {
            return "COMMAND_TOO_OLD";
        }
        holds.create(a, version, hash, now, expiry, c);
        return null;
    }

    /**
     * @return owned live observation, or 404 without disclosing another owner's hold.
     */
    @Transactional(readOnly = true, timeout = 10)
    public HoldView get(UUID owner, UUID id) {
        return holds.find(owner, id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Hold not found"));
    }

    /**
     * @return null on successful or already completed release.
     */
    public String release(Allocation a, long version, String hash) {
        holds.lock(a.holdId());
        var found = holds.find(a.ownerId(), a.holdId());
        if (found.isEmpty()) {
            return "HOLD_NOT_FOUND";
        }
        var h = found.orElseThrow();
        holds.lockSeats(h.occurrenceId(), h.seatIds());
        if (!h.occurrenceId().equals(a.occurrenceId())
                || !new HashSet<>(h.seatIds()).equals(new HashSet<>(a.seatIds()))
                || h.catalogVersion() != version
                || !h.contentHash().equals(hash)) {
            return "HOLD_BINDING_MISMATCH";
        }
        if (Set.of("CONFIRMED", "CANCELLED").contains(h.status())) {
            return "HOLD_IS_PURCHASE";
        }
        holds.release(h.id(), holds.now());
        return null;
    }
}
