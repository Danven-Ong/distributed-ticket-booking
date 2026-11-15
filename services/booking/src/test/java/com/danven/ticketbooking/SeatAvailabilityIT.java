package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.booking.CheckoutService;
import com.danven.ticketbooking.booking.PaymentObservation;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.*;
import java.net.http.*;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.*;

import javax.sql.DataSource;

/** Public HTTP reads against real PostgreSQL, including committed/uncommitted allocation races. */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "payment.worker.enabled=false")
class SeatAvailabilityIT {
    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired CheckoutService checkouts;
    @Autowired DataSource dataSource;

    @Test
    void publicSnapshotIncludesEverySeatInLayoutOrderAndOnlyPublicFields() throws Exception {
        var event = event("A2", "A10", "A1");
        // Allocation lazily creates inventory. Both an absent row and an unclaimed row are available.
        jdbc.update(
                "INSERT INTO booking.seat_inventory(occurrence_id,seat_id) VALUES (?,?)",
                event.id(),
                event.seats().getFirst());
        try (var anonymous = new Browser(null)) {
            var response = anonymous.get(path(event));
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.headers().firstValue("Cache-Control")).contains("no-store");
            assertThat(response.headers().firstValue("X-Request-ID")).isPresent();
            var body = tree(response);
            assertThat(body.propertyNames()).containsExactlyInAnyOrder("occurrenceId", "startsAt", "asOf", "seats");
            assertThat(body.path("occurrenceId").asText()).isEqualTo(event.id().toString());
            assertThat(Instant.parse(body.path("startsAt").asText())).isEqualTo(Instant.parse("2028-01-01T12:00:00Z"));
            var databaseNow = jdbc.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
            assertThat(Instant.parse(body.path("asOf").asText())).isBeforeOrEqualTo(databaseNow);
            assertThat(ids(body)).containsExactly(event.seats().get(2), event.seats().get(1), event.seats().get(0));
            for (var seat : body.path("seats")) {
                assertThat(seat.propertyNames()).containsExactlyInAnyOrder("id", "status");
                assertThat(seat.path("status").asText()).isEqualTo("AVAILABLE");
            }
            // The read must not initialize missing inventory rows.
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT count(*) FROM booking.seat_inventory WHERE occurrence_id=?",
                                    Integer.class,
                                    event.id()))
                    .isEqualTo(1);
        }
    }

    @Test
    void distinguishesMissingMalformedEmptyAndStartedPerformances() throws Exception {
        var empty = event();
        var past = event("A1");
        jdbc.update(
                "UPDATE catalog.event_occurrence SET starts_at=clock_timestamp()-interval '1 day' WHERE id=?",
                past.id());
        try (var anonymous = new Browser(null)) {
            for (var entry : Map.of("not-a-uuid", 400, UUID.randomUUID().toString(), 404).entrySet()) {
                var response = anonymous.get("/api/v1/events/" + entry.getKey() + "/availability");
                assertThat(response.statusCode()).isEqualTo(entry.getValue());
                assertThat(response.headers().firstValue("Content-Type").orElse(""))
                        .startsWith("application/problem+json");
                assertThat(tree(response).path("status").asInt()).isEqualTo(entry.getValue());
            }
            var response = anonymous.get(path(empty));
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(tree(response).path("seats").size()).isZero();
            assertThat(Instant.parse(tree(response).path("asOf").asText())).isNotNull();
            assertThat(anonymous.get(path(past)).statusCode()).isEqualTo(200);
            assertThat(statuses(tree(anonymous.get(path(past))))).containsExactly("AVAILABLE");
        }
    }

    @Test
    void evaluatesActiveExpiredReleasedAndReplacementHoldsWithoutExposingTheirIdentities() throws Exception {
        var event = event("A1", "A2", "A3", "A4");
        try (var alice = new Browser("alice");
                var bob = new Browser("bob");
                var anonymous = new Browser(null)) {
            UUID active = hold(alice, event, List.of(event.seats().get(0)));
            UUID expired = hold(alice, event, List.of(event.seats().get(1)));
            UUID released = hold(alice, event, List.of(event.seats().get(2)));
            expire(expired);
            assertThat(alice.send("DELETE", "/api/v1/holds/" + released, null).statusCode()).isEqualTo(204);
            // Also cover a released hold whose pointer has not been cleared.
            jdbc.update(
                    "UPDATE booking.seat_inventory SET hold_id=? WHERE occurrence_id=? AND seat_id=?",
                    released,
                    event.id(),
                    event.seats().get(2));
            var snapshot = tree(anonymous.get(path(event)));
            assertThat(statuses(snapshot)).containsExactly("HELD", "AVAILABLE", "AVAILABLE", "AVAILABLE");
            var expiry =
                    jdbc.queryForObject("SELECT expires_at FROM booking.hold WHERE id=?", OffsetDateTime.class, active)
                            .toInstant();
            assertThat(expiry).isAfter(Instant.parse(snapshot.path("asOf").asText()));
            UUID replacement = hold(bob, event, List.of(event.seats().get(1)));
            assertThat(alice.send("DELETE", "/api/v1/holds/" + expired, null).statusCode()).isEqualTo(204);
            for (var browser : List.of(anonymous, alice, bob)) {
                var body = tree(browser.get(path(event)));
                assertThat(statuses(body)).containsExactly("HELD", "HELD", "AVAILABLE", "AVAILABLE");
                assertThat(body.propertyNames()).containsExactlyInAnyOrder("occurrenceId", "startsAt", "asOf", "seats");
                for (var seat : body.path("seats")) {
                    assertThat(seat.propertyNames()).containsExactlyInAnyOrder("id", "status");
                }
            }
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT hold_id FROM booking.seat_inventory WHERE occurrence_id=? AND seat_id=?",
                                    UUID.class,
                                    event.id(),
                                    event.seats().get(1)))
                    .isEqualTo(replacement);
        }
    }

    @Test
    void confirmedBookingStaysBookedAfterOriginalHoldExpires() throws Exception {
        var event = event("A1", "A2");
        try (var alice = new Browser("alice");
                var anonymous = new Browser(null)) {
            UUID hold = hold(alice, event, event.seats());
            var response = alice.send("POST", "/api/v1/checkouts", Map.of("holdId", hold));
            assertThat(response.statusCode()).isEqualTo(201);
            var checkout = tree(response);
            UUID checkoutId = UUID.fromString(checkout.path("id").asText());
            checkouts.apply(
                    checkouts.work(UUID.fromString(checkout.path("paymentRequest").path("id").asText())),
                    new PaymentObservation(
                            checkoutId,
                            UUID.randomUUID(),
                            null,
                            checkout.path("amountMinor").asLong(),
                            "SGD",
                            Instant.parse(checkout.path("deadline").asText()),
                            "SUCCEEDED",
                            1,
                            false,
                            null),
                    false);
            assertThat(statuses(tree(anonymous.get(path(event))))).containsExactly("BOOKED", "BOOKED");
            expire(hold);
            assertThat(statuses(tree(anonymous.get(path(event))))).containsExactly("BOOKED", "BOOKED");
        }
    }

    @Test
    void displayedAvailabilityDoesNotGuaranteeAllocation() throws Exception {
        var event = event("A1");
        try (var alice = new Browser("alice");
                var bob = new Browser("bob")) {
            assertThat(statuses(tree(alice.get(path(event))))).containsExactly("AVAILABLE");
            hold(bob, event, event.seats());
            assertThat(
                            alice.send(
                                            "POST",
                                            "/api/v1/holds",
                                            Map.of("occurrenceId", event.id(), "seatIds", event.seats()))
                                    .statusCode())
                    .isEqualTo(409);
            assertThat(statuses(tree(alice.get(path(event))))).containsExactly("HELD");
        }
    }

    @Test
    void readDoesNotWaitForAllocationLocksOrExposeUncommittedPartialChanges() throws Exception {
        var event = event("A1", "A2");
        try (var alice = new Browser("alice");
                var anonymous = new Browser(null)) {
            hold(alice, event, event.seats());
            try (var connection = dataSource.getConnection()) {
                connection.setAutoCommit(false);
                try {
                    try (var update =
                            connection.prepareStatement(
                                    "UPDATE booking.seat_inventory SET hold_id=NULL WHERE occurrence_id=? AND seat_id=?")) {
                        update.setObject(1, event.id());
                        update.setObject(2, event.seats().get(0));
                        update.executeUpdate();
                        // This request must finish before commit; a locking read would time out.
                        assertThat(statuses(tree(anonymous.get(path(event))))).containsExactly("HELD", "HELD");
                        update.setObject(2, event.seats().get(1));
                        update.executeUpdate();
                    }
                    connection.commit();
                } finally {
                    connection.rollback();
                }
            }
            assertThat(statuses(tree(anonymous.get(path(event))))).containsExactly("AVAILABLE", "AVAILABLE");
        }
    }

    private Event event(String... labels) {
        UUID id = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO catalog.event_occurrence VALUES (?, 'Availability test', 'Hall', '2028-01-01T12:00:00Z', 'SGD')",
                id);
        var seats = new ArrayList<UUID>();
        for (String label : labels) {
            UUID seat = UUID.randomUUID();
            seats.add(seat);
            jdbc.update("INSERT INTO catalog.seat VALUES (?, ?, ?, 10000)", id, seat, label);
        }
        return new Event(id, seats);
    }

    private UUID hold(Browser browser, Event event, List<UUID> seats) throws Exception {
        var response = browser.send("POST", "/api/v1/holds", Map.of("occurrenceId", event.id(), "seatIds", seats));
        assertThat(response.statusCode()).isEqualTo(201);
        return UUID.fromString(tree(response).path("id").asText());
    }

    private void expire(UUID hold) {
        jdbc.update(
                "UPDATE booking.hold SET created_at=clock_timestamp()-interval '10 minutes', expires_at=clock_timestamp()-interval '1 minute' WHERE id=?",
                hold);
    }

    private String path(Event event) {
        return "/api/v1/events/" + event.id() + "/availability";
    }

    private List<String> statuses(JsonNode snapshot) {
        var result = new ArrayList<String>();
        snapshot.path("seats").forEach(seat -> result.add(seat.path("status").asText()));
        return result;
    }

    private List<UUID> ids(JsonNode snapshot) {
        var result = new ArrayList<UUID>();
        snapshot.path("seats").forEach(seat -> result.add(UUID.fromString(seat.path("id").asText())));
        return result;
    }

    private JsonNode tree(HttpResponse<String> response) {
        return json.readTree(response.body());
    }

    private record Event(UUID id, List<UUID> seats) {}

    private final class Browser implements AutoCloseable {
        final HttpClient client =
                HttpClient.newBuilder().cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL)).build();
        String csrf;

        Browser(String user) throws Exception {
            if (user != null) {
                csrf = tree(get("/api/v1/auth/csrf")).path("token").asText();
                var login =
                        HttpRequest.newBuilder(uri("/api/v1/auth/login"))
                                .header("Content-Type", "application/x-www-form-urlencoded")
                                .header("X-CSRF-TOKEN", csrf)
                                .POST(
                                        HttpRequest.BodyPublishers.ofString(
                                                "username=" + user + "&password=demo-password"))
                                .build();
                assertThat(client.send(login, HttpResponse.BodyHandlers.ofString()).statusCode()).isEqualTo(200);
                csrf = tree(get("/api/v1/auth/csrf")).path("token").asText();
            }
        }

        HttpResponse<String> get(String path) throws Exception {
            return client.send(
                    HttpRequest.newBuilder(uri(path)).timeout(Duration.ofSeconds(5)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> send(String method, String path, Object body) throws Exception {
            var publisher =
                    body == null
                            ? HttpRequest.BodyPublishers.noBody()
                            : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body));
            return client.send(
                    HttpRequest.newBuilder(uri(path))
                            .timeout(Duration.ofSeconds(10))
                            .header("Content-Type", "application/json")
                            .header("X-CSRF-TOKEN", csrf)
                            .header("Idempotency-Key", UUID.randomUUID().toString())
                            .method(method, publisher)
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        URI uri(String path) {
            return URI.create("http://localhost:" + port + path);
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
