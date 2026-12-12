package com.danven.ticketbooking.integrations.inventory;

import com.danven.ticketbooking.messaging.MessageContracts.HoldView;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.java11.instrument.binder.jdk.MicrometerHttpClient;
import io.micrometer.observation.ObservationRegistry;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.*;

import java.net.*;
import java.net.http.*;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

/** Authenticated HTTP reads only; all Inventory mutations use durable Kafka commands. */
@Component
public class InventoryServiceClient implements AutoCloseable {
    /** The JDK client that owns connections and threads; closed on shutdown. */
    private final HttpClient transport;
    /** What reads send through: the transport itself, or an observing wrapper that does not close it. */
    private final HttpClient http;
    private final ObjectMapper json;
    private final URI base;
    private final String token;

    public InventoryServiceClient(
            ObjectMapper json,
            @Value("${inventory.url:http://localhost:8083}") URI base,
            @Value("${inventory.read-token:}") String token) {
        this(json, base, token, plainClient(), null, null);
    }

    /**
     * @param json service serializer
     * @param base Inventory base URL
     * @param token read credential
     * @param meters service meter registry
     * @param observations service observation registry; each read gets one CLIENT span and propagates its context
     */
    @Autowired
    public InventoryServiceClient(
            ObjectMapper json,
            @Value("${inventory.url:http://localhost:8083}") URI base,
            @Value("${inventory.read-token:}") String token,
            MeterRegistry meters,
            ObservationRegistry observations) {
        this(json, base, token, plainClient(), meters, observations);
    }

    private InventoryServiceClient(
            ObjectMapper json,
            URI base,
            String token,
            HttpClient transport,
            MeterRegistry meters,
            ObservationRegistry observations) {
        this.transport = transport;
        this.http = meters == null
                ? transport
                : MicrometerHttpClient.instrumentationBuilder(transport, meters)
                        .observationRegistry(observations)
                        .build();
        this.json = json;
        this.base = base;
        this.token = token;
    }

    private static HttpClient plainClient() {
        return HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    }

    /**
     * @return current owned observation; transport failure is 503, never proof of expiry.
     */
    public HoldView hold(UUID owner, UUID id) {
        try {
            var h = json.treeToValue(read("/internal/v1/holds/" + id + "?owner=" + owner), HoldView.class);
            if (h == null
                    || !id.equals(h.id())
                    || !owner.equals(h.ownerId())
                    || h.occurrenceId() == null
                    || h.asOf() == null
                    || h.createdAt() == null
                    || h.expiresAt() == null
                    || !h.expiresAt().isAfter(h.createdAt())
                    || h.status() == null
                    || !Set.of("ACTIVE", "EXPIRED", "RELEASED", "CONFIRMED", "CANCELLED").contains(h.status())
                    || h.catalogVersion() < 1
                    || h.contentHash() == null
                    || !h.contentHash().matches("[a-f0-9]{64}")
                    || h.seatIds() == null
                    || h.seatIds().isEmpty()
                    || h.seatIds().size() > 6
                    || h.seatIds().contains(null)
                    || new HashSet<>(h.seatIds()).size() != h.seatIds().size()
                    || h.prices() == null
                    || h.prices().size() != h.seatIds().size()
                    || h.prices().stream().anyMatch(p -> p == null || p.seatId() == null || p.priceMinor() < 0)
                    || !new HashSet<>(h.prices().stream().map(p -> p.seatId()).toList())
                            .equals(new HashSet<>(h.seatIds()))) {
                throw unavailable();
            }
            return h;
        } catch (ResponseStatusException e) {
            throw e;
        } catch (RuntimeException e) {
            throw unavailable();
        }
    }

    /**
     * @return public allocation facts observed at Inventory database time; malformed/unavailable reads fail with 503.
     */
    public JsonNode availability(UUID id) {
        try {
            var view = read("/internal/v1/events/" + id + "/availability");
            if (!id.toString().equals(view.path("occurrenceId").asText()) || !view.path("seats").isArray()) {
                throw unavailable();
            }
            Instant.parse(view.path("startsAt").asText());
            Instant.parse(view.path("asOf").asText());
            for (var seat : view.path("seats")) {
                UUID.fromString(seat.path("seatId").asText());
                if (!Set.of("AVAILABLE", "HELD", "BOOKED").contains(seat.path("status").asText())) {
                    throw unavailable();
                }
            }
            return view;
        } catch (ResponseStatusException e) {
            throw e;
        } catch (RuntimeException e) {
            throw unavailable();
        }
    }

    private JsonNode read(String path) {
        try {
            var response =
                    http.send(
                            HttpRequest.newBuilder(base.resolve(path))
                                    .timeout(Duration.ofSeconds(2))
                                    .header("Authorization", "Bearer " + token)
                                    .GET()
                                    .build(),
                            HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 404) {
                throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Inventory resource not found");
            }
            if (response.statusCode() != 200) {
                throw unavailable();
            }
            return json.readTree(response.body());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw unavailable();
        } catch (java.io.IOException e) {
            throw unavailable();
        } catch (ResponseStatusException e) {
            throw e;
        } catch (RuntimeException e) {
            throw unavailable();
        }
    }

    private static ResponseStatusException unavailable() {
        return new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE, "Live Inventory observation unavailable");
    }

    @Override
    public void close() {
        // MicrometerHttpClient does not delegate close(); closing it alone would leave the JDK client running.
        transport.close();
    }
}
