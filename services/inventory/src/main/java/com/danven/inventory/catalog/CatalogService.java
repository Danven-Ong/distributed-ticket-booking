package com.danven.inventory.catalog;

import static com.danven.inventory.messaging.MessageContracts.*;

import com.danven.inventory.messaging.*;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.ObjectMapper;

import java.util.*;

/** Inventory's local Catalog reads and installation workflow; persistence belongs to CatalogRepository. */
@Service
public class CatalogService implements MessageHandler {
    private final CatalogRepository repository;
    private final ObjectMapper json;
    private final MessagingService messages;
    private final com.danven.inventory.allocation.HoldRepository holds;

    public CatalogService(
            CatalogRepository repository,
            ObjectMapper json,
            MessagingService messages,
            com.danven.inventory.allocation.HoldRepository holds) {
        this.holds = holds;
        this.repository = repository;
        this.json = json;
        this.messages = messages;
    }

    /**
     * @param occurrenceId occurrence whose locally installed definitions are being inspected
     * @return version/hash and installation time, using the existing read response fields
     * @throws ResponseStatusException 404 if the Catalog has not been installed
     */
    public Map<String, Object> get(UUID occurrenceId) {
        var catalog =
                repository
                        .find(occurrenceId, false)
                        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Catalog not installed"));
        return Map.of(
                "occurrenceId",
                catalog.occurrenceId(),
                "version",
                catalog.version(),
                "contentHash",
                catalog.contentHash(),
                "installedAt",
                catalog.installedAt());
    }

    /**
     * @param message authenticated publication; caller atomically owns receipt, installation and result outbox
     */
    @Override
    public void apply(Message message) {
        if (!"CatalogPublished".equals(message.type())) {
            throw new Invalid("Unsupported publication type");
        }
        var p = message.payload();
        var c = p.catalog();
        if (c == null
                || !message.aggregateId().equals(c.occurrenceId())
                || c.version() != p.catalogVersion()
                || c.title() == null
                || c.title().isBlank()
                || c.title().length() > 200
                || c.venue() == null
                || c.venue().isBlank()
                || c.venue().length() > 200
                || c.startsAt() == null
                || !"SGD".equals(c.currency())
                || c.maximumSeats() != 6
                || c.holdSeconds() != 300
                || c.seats() == null
                || c.seats().isEmpty()
                || c.seats().size() > 100000) {
            throw new Invalid("Invalid catalog snapshot");
        }
        UUID previous = null;
        var labels = new HashSet<String>();
        for (var seat : c.seats()) {
            if (seat == null
                    || seat.id() == null
                    || seat.label() == null
                    || seat.label().isBlank()
                    || seat.label().length() > 20
                    || seat.priceMinor() < 0
                    || !labels.add(seat.label())
                    || (previous != null && previous.toString().compareTo(seat.id().toString()) >= 0)) {
                throw new Invalid("Invalid or unsorted catalog seats");
            }
            previous = seat.id();
        }
        String snapshot = json.writeValueAsString(c);
        if (!hash(snapshot).equals(p.contentHash())) {
            throw new Invalid("Catalog hash mismatch");
        }
        repository.lockOccurrence(message.aggregateId());
        var installed = repository.find(message.aggregateId(), true);
        String reason = null;
        if (installed.isPresent()) {
            var current = installed.orElseThrow();
            if (holds.hasHolds(c.occurrenceId()) && !current.contentHash().equals(p.contentHash())) {
                reason = "FROZEN_CATALOG";
            } else if (current.version() > c.version()) {
                reason = "STALE_VERSION";
            } else if (current.version() == c.version() && !current.contentHash().equals(p.contentHash())) {
                reason = "VERSION_HASH_CONFLICT";
            }
        }
        if (reason == null) {
            repository.install(c.occurrenceId(), c.version(), p.contentHash(), snapshot);
            holds.initialize(c);
        }
        var now = repository.now();
        messages.enqueue(
                new Message(
                        UUID.randomUUID(),
                        message.operationId(),
                        "CatalogInstallationResult",
                        1,
                        "inventory",
                        "occurrence",
                        message.aggregateId(),
                        message.sequence(),
                        message.correlationId(),
                        message.messageId(),
                        now,
                        new Payload(
                                c.version(), p.contentHash(), null, reason == null ? "ACCEPTED" : "REJECTED", reason)),
                "inventory.catalog-results.v1");
    }
}
