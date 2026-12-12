package com.danven.ticketbooking.integrations.inventory;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.messaging.MessageContracts.*;

import org.junit.jupiter.api.Test;
import org.springframework.web.server.ResponseStatusException;

import tools.jackson.databind.ObjectMapper;

import java.net.*;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.atomic.*;

/** Invalid authoritative reads must never become usable holds or fabricated availability. */
class InventoryServiceClientTest {
    @Test
    void malformedForeignAndUnavailableObservationsFailClosedWithoutInventingExpiry() throws Exception {
        var json = new ObjectMapper();
        UUID owner = UUID.randomUUID(), id = UUID.randomUUID(), event = UUID.randomUUID(), seat = UUID.randomUUID();
        var body = new AtomicReference<>("not-json");
        var status = new AtomicInteger(200);
        var server = com.sun.net.httpserver.HttpServer.create(new InetSocketAddress(0), 0);
        server.createContext(
                "/",
                exchange -> {
                    try (exchange) {
                        byte[] bytes = body.get().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(status.get(), bytes.length);
                        exchange.getResponseBody().write(bytes);
                    }
                });
        server.start();
        try (var client =
                new InventoryServiceClient(
                        json, URI.create("http://localhost:" + server.getAddress().getPort()), "test-read-token")) {
            assertFailure(() -> client.hold(owner, id), 503);
            body.set(
                    json.writeValueAsString(
                            new HoldView(
                                    id,
                                    UUID.randomUUID(),
                                    event,
                                    List.of(seat),
                                    "ACTIVE",
                                    Instant.now(),
                                    Instant.now().plusSeconds(100),
                                    1,
                                    "0".repeat(64),
                                    List.of(new Price(seat, 10000)),
                                    Instant.now())));
            assertFailure(() -> client.hold(owner, id), 503);
            body.set("{}");
            assertFailure(() -> client.availability(event), 503);
            status.set(404);
            assertFailure(() -> client.hold(owner, id), 404);
            status.set(503);
            assertFailure(() -> client.hold(owner, id), 503);
        } finally {
            server.stop(0);
        }
    }

    void assertFailure(Runnable call, int status) {
        assertThatThrownBy(call::run)
                .isInstanceOfSatisfying(
                        ResponseStatusException.class, e -> assertThat(e.getStatusCode().value()).isEqualTo(status));
    }

    @Test
    void closingTheInstrumentedClientStopsTheUnderlyingJdkClient() throws Exception {
        var client = new InventoryServiceClient(
                new ObjectMapper(),
                URI.create("http://localhost:1"),
                "test-read-token",
                new io.micrometer.core.instrument.simple.SimpleMeterRegistry(),
                io.micrometer.observation.ObservationRegistry.create());
        var field = InventoryServiceClient.class.getDeclaredField("transport");
        field.setAccessible(true);
        var transport = (java.net.http.HttpClient) field.get(client);

        client.close();

        assertThat(transport.isTerminated()).as("the JDK client is shut down, not only its observing wrapper").isTrue();
    }
}
