package com.danven.ticketbooking.catalog;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import com.danven.ticketbooking.messaging.*;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.ObjectMapper;

import java.time.*;
import java.util.*;

/** Catalog browsing and publication workflows; readiness is informational until Inventory ownership cutover. */
@Service
public class CatalogService implements MessageHandler {
    private final CatalogRepository repository;
    private final ObjectMapper json;
    private final MessagingService messages;

    public CatalogService(CatalogRepository repository, ObjectMapper json, MessagingService messages) {
        this.repository = repository;
        this.json = json;
        this.messages = messages;
    }

    /**
     * @param limit maximum number of events, validated by the HTTP boundary
     * @param offset records to skip, validated by the HTTP boundary
     * @return events ordered by start time and UUID; no live availability checks
     */
    @Transactional(readOnly = true, timeout = 10)
    public List<EventResponse> events(int limit, int offset) {
        return repository.findEvents(limit, offset);
    }

    /**
     * @param id occurrence identity
     * @return event definitions
     * @throws ResponseStatusException 404 if the occurrence does not exist
     */
    @Transactional(readOnly = true, timeout = 10)
    public EventResponse event(UUID id) {
        return repository
                .findEvent(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Event occurrence not found"));
    }

    /**
     * @param id occurrence identity
     * @return seat definitions in label order, possibly empty for an existing event
     * @throws ResponseStatusException 404 if the occurrence does not exist
     */
    @Transactional(readOnly = true, timeout = 10)
    public List<SeatResponse> seats(UUID id) {
        event(id);
        return repository.findSeats(id);
    }

    /**
     * Freezes one occurrence and atomically queues its first publication. Repeated calls return that publication.
     *
     * @param occurrence stable Catalog identity
     * @return saved publication, possibly still awaiting Inventory
     * @throws ResponseStatusException 404 unknown occurrence, 409 empty layout or already started
     */
    @Transactional(timeout = 10)
    public Status publish(UUID occurrence) {
        var event =
                repository
                        .lockEvent(occurrence)
                        .orElseThrow(
                                () -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Event occurrence not found"));
        if (repository.findPublication(occurrence, false).isPresent()) return status(occurrence);
        if (event.title().length() > 200 || event.venue().length() > 200) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Publication display terms exceed wire limits");
        }
        var seats =
                repository.publicationSeats(occurrence).stream()
                        .map(seat -> new Seat(seat.id(), seat.label(), seat.priceMinor()))
                        .toList();
        var now = repository.now();
        if (seats.isEmpty() || !event.startsAt().isAfter(now))
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Publication needs seats and a future start");
        var catalog =
                new Catalog(
                        occurrence, 1, event.title(), event.venue(), event.startsAt(), event.currency(), 6, 300, seats);
        String snapshot = json.writeValueAsString(catalog), hash = hash(snapshot);
        if (snapshot.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 512000)
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Catalog snapshot exceeds 512KB limit");
        UUID id = UUID.randomUUID();
        var message =
                new Message(
                        id,
                        id,
                        "CatalogPublished",
                        1,
                        "booking",
                        "occurrence",
                        occurrence,
                        1,
                        id,
                        id,
                        now,
                        new Payload(1, hash, catalog, null, null));
        repository.savePublication(occurrence, catalog.version(), hash, snapshot, id);
        messages.enqueue(message, "catalog.publications.v1");
        return status(occurrence);
    }

    /**
     * @param occurrence Catalog identity
     * @return saved readiness and source version/hash; never implies sales opened
     */
    @Transactional(readOnly = true, timeout = 10)
    public Status status(UUID occurrence) {
        var publication =
                repository
                        .findPublication(occurrence, false)
                        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Publication not found"));
        return new Status(
                publication.occurrenceId(),
                publication.version(),
                publication.contentHash(),
                publication.status(),
                publication.reason(),
                publication.readyAt());
    }

    /** Applies only a readiness result bound to the saved publication; receipt and state commit together. */
    @Override
    public void apply(Message message) {
        if (!"CatalogInstallationResult".equals(message.type())) throw new Invalid("Unsupported readiness result type");
        var p = message.payload();
        var publication =
                repository
                        .findPublication(message.aggregateId(), true)
                        .orElseThrow(() -> new Invalid("Readiness has no publication"));
        if (publication.version() != p.catalogVersion()
                || !publication.contentHash().equals(p.contentHash())
                || !publication.messageId().equals(message.operationId())
                || !publication.messageId().equals(message.causationId())
                || !message.operationId().equals(message.correlationId()))
            throw new Invalid("Readiness binding mismatch");
        if (p.outcome() == null || !Set.of("ACCEPTED", "REJECTED").contains(p.outcome()))
            throw new Invalid("Unknown installation outcome");
        String target = "ACCEPTED".equals(p.outcome()) ? "INVENTORY_READY" : "REJECTED";
        if (!"PUBLISHING".equals(publication.status()) && !target.equals(publication.status()))
            throw new Invalid("Conflicting readiness outcome");
        repository.updateReadiness(message.aggregateId(), target, p.reason());
    }

    /**
     * Publication readiness observed by Booking; this does not open sales.
     *
     * @param occurrenceId source Catalog occurrence
     * @param version saved snapshot version
     * @param contentHash fingerprint acknowledged by Inventory
     * @param status PUBLISHING, INVENTORY_READY or REJECTED
     * @param reason optional Inventory rejection code
     * @param readyAt Booking's acknowledgement observation time, null until accepted
     */
    public record Status(
            UUID occurrenceId, long version, String contentHash, String status, String reason, Instant readyAt) {}
}
