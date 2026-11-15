package com.danven.ticketbooking.booking;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.time.Duration;
import java.util.Comparator;
import java.util.UUID;
import java.util.stream.Collectors;

/** Short PostgreSQL transactions; no network calls, JVM locks or hidden allocation retries. */
@Service
class HoldService {
    private final HoldRepository repository;

    HoldService(HoldRepository repository) {
        this.repository = repository;
    }

    /**
     * Claims a durable owner/key and allocates every seat in the same transaction.
     *
     * @param owner trusted account ID
     * @param key stable retry identity, retained with the hold without automatic pruning
     * @param request validated bounded membership
     * @return new allocation or original hold with its current lifecycle state
     * @throws ResponseStatusException on invalid input, missing inventory or a business conflict
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public Creation create(UUID owner, String key, CreateHoldRequest request) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) {
            throw error(HttpStatus.BAD_REQUEST, "Invalid Idempotency-Key");
        }
        if (request.seatIds().stream().distinct().count() != request.seatIds().size()) {
            throw error(HttpStatus.BAD_REQUEST, "Seat IDs must be distinct");
        }
        var seats = request.seatIds().stream().sorted(Comparator.comparing(UUID::toString)).toList();
        String binding = seats.stream().map(UUID::toString).collect(Collectors.joining(","));
        repository.limitWaits();
        var known = repository.findKey(owner, key);
        if (known.isPresent()) {
            return replay(owner, request.occurrenceId(), binding, known.get());
        }
        var start =
                repository
                        .eventStart(request.occurrenceId())
                        .orElseThrow(() -> error(HttpStatus.NOT_FOUND, "Event occurrence not found"));
        UUID id = UUID.randomUUID();
        if (!repository.claim(id, owner, request.occurrenceId(), key, binding)) {
            return replay(owner, request.occurrenceId(), binding, repository.findKey(owner, key).orElseThrow());
        }
        repository.initializeInventory(request.occurrenceId(), seats);
        var inventory = repository.lockSeats(request.occurrenceId(), seats);
        if (inventory.size() != seats.size()) {
            throw error(HttpStatus.NOT_FOUND, "Seat not found in event occurrence");
        }
        var now = repository.now(); // Transaction-start time is stale after a lock wait.
        if (!start.isAfter(now)) {
            throw error(HttpStatus.CONFLICT, "Event occurrence has started");
        }
        if (repository.occupied(request.occurrenceId(), seats, now)) {
            throw error(HttpStatus.CONFLICT, "One or more seats are already held");
        }
        var expiry = now.plus(Duration.ofMinutes(5));
        if (expiry.isAfter(start)) {
            expiry = start;
        }
        repository.allocate(id, request.occurrenceId(), seats, now, expiry);
        return new Creation(get(owner, id), true);
    }

    /**
     * @param owner trusted owner identity
     * @param id stable hold identity
     * @return owned hold, with expiry computed by PostgreSQL
     * @throws ResponseStatusException 404 without disclosing another owner's hold
     */
    @Transactional(readOnly = true, timeout = 10)
    public HoldResponse get(UUID owner, UUID id) {
        return repository.find(owner, id, false).orElseThrow(() -> error(HttpStatus.NOT_FOUND, "Hold not found"));
    }

    /**
     * @param owner trusted owner identity
     * @param id stable hold identity
     * @throws ResponseStatusException 404 without disclosing another owner's hold
     */
    @Transactional(isolation = Isolation.READ_COMMITTED, timeout = 10)
    public void release(UUID owner, UUID id) {
        repository.limitWaits();
        var hold = repository.find(owner, id, true).orElseThrow(() -> error(HttpStatus.NOT_FOUND, "Hold not found"));
        if (java.util.Set.of("CONFIRMED", "CANCELLED").contains(hold.status())) {
            throw error(HttpStatus.CONFLICT, "Hold has become a purchase and cannot be released");
        }
        repository.release(hold);
    }

    private static ResponseStatusException error(HttpStatus status, String detail) {
        return new ResponseStatusException(status, detail);
    }

    private Creation replay(UUID owner, UUID occurrence, String binding, HoldRepository.Existing existing) {
        if (!existing.occurrence().equals(occurrence) || !existing.seats().equals(binding)) {
            throw error(HttpStatus.CONFLICT, "Idempotency-Key is bound to another request");
        }
        return new Creation(get(owner, existing.id()), false);
    }

    record Creation(HoldResponse hold, boolean created) {}
}
