package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.booking.CheckoutService;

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
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;

/** Real HTTP/session and PostgreSQL reads over explicitly seeded historical purchase fixtures. */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "payment.worker.enabled=false")
class BookingIT {
    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired CheckoutService checkouts;

    @Test
    void detailUsesConfirmedMembershipAndSavedPricesAndConcealsOtherOwners() throws Exception {
        try (var alice = new Browser("alice");
                var bob = new Browser("bob");
                var anonymous = new Browser(null)) {
            var purchase = purchase(alice, 2, true);
            UUID booking = purchase.booking();
            jdbc.update(
                    "UPDATE catalog.seat SET price_minor=999, label='Changed-' || label WHERE" + " occurrence_id=?",
                    purchase.event());
            var response = alice.get("/api/v1/bookings/" + booking);
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.headers().firstValue("Cache-Control")).contains("no-store");
            var detail = tree(response);
            assertThat(detail.path("id").asText()).isEqualTo(booking.toString());
            assertThat(detail.path("checkoutId").asText()).isEqualTo(purchase.checkout().toString());
            assertThat(detail.path("holdId").asText()).isEqualTo(purchase.hold().toString());
            assertThat(detail.path("event").path("id").asText()).isEqualTo(purchase.event().toString());
            assertThat(detail.path("status").asText()).isEqualTo("CONFIRMED");
            assertThat(detail.path("currency").asText()).isEqualTo("SGD");
            assertThat(detail.path("amountMinor").asLong()).isEqualTo(20100);
            assertThat(detail.path("seats").size()).isEqualTo(2);
            var saved = jdbc.queryForMap("SELECT confirmed_at FROM booking.confirmed_booking WHERE id=?", booking);
            assertThat(Instant.parse(detail.path("confirmedAt").asText()))
                    .isEqualTo(((java.sql.Timestamp) saved.get("confirmed_at")).toInstant());
            long sum = 0;
            for (var seat : detail.path("seats")) {
                UUID seatId = UUID.fromString(seat.path("seatId").asText());
                assertThat(seat.path("label").asText()).startsWith("Changed-");
                assertThat(seat.path("priceMinor").asLong())
                        .isEqualTo(
                                jdbc.queryForObject(
                                        "SELECT price_minor FROM booking.checkout_seat WHERE"
                                                + " checkout_id=? AND seat_id=?",
                                        Long.class,
                                        purchase.checkout(),
                                        seatId));
                assertThat(
                                jdbc.queryForObject(
                                        "SELECT count(*) FROM booking.booked_seat WHERE"
                                                + " booking_id=? AND seat_id=?",
                                        Integer.class,
                                        booking,
                                        seatId))
                        .isEqualTo(1);
                sum += seat.path("priceMinor").asLong();
            }
            assertThat(sum).isEqualTo(detail.path("amountMinor").asLong());
            var denied = bob.get("/api/v1/bookings/" + booking);
            var missing = bob.get("/api/v1/bookings/" + UUID.randomUUID());
            assertThat(denied.statusCode()).isEqualTo(404);
            assertThat(tree(denied).path("detail")).isEqualTo(tree(missing).path("detail"));
            assertThat(anonymous.get("/api/v1/bookings/" + booking).statusCode()).isEqualTo(401);
            assertThat(anonymous.get("/api/v1/bookings").statusCode()).isEqualTo(401);
        }
    }

    @Test
    void historyPagesTiesWithoutSplittingSeatsAndContinuesAfterNewerInsert() throws Exception {
        try (var alice = new Browser("alice");
                var bob = new Browser("bob")) {
            var first = purchase(alice, 2, true);
            var second = purchase(alice, 3, true);
            var third = purchase(alice, 1, true);
            var other = purchase(bob, 1, true);
            purchase(alice, 1, false); // An unresolved checkout is not a booking.
            var expected = new ArrayList<>(List.of(first.booking(), second.booking(), third.booking()));
            // UUID strings sort in the same unsigned byte order as PostgreSQL UUIDs.
            expected.sort(Comparator.comparing(UUID::toString).reversed());
            for (UUID id : expected) {
                jdbc.update(
                        "UPDATE booking.confirmed_booking SET confirmed_at='9000-01-01T00:00:00Z'" + " WHERE id=?", id);
            }
            var response = alice.get("/api/v1/bookings?limit=2");
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.headers().firstValue("Cache-Control")).contains("no-store");
            var page = tree(response);
            assertThat(page.path("items").size()).isEqualTo(2);
            for (int i = 0; i < 2; i++) {
                var summary = page.path("items").get(i);
                assertThat(summary.path("id").asText()).isEqualTo(expected.get(i).toString());
                var detail = tree(alice.get("/api/v1/bookings/" + expected.get(i)));
                for (String field : List.of("confirmedAt", "status", "event", "amountMinor", "currency")) {
                    assertThat(summary.path(field)).isEqualTo(detail.path(field));
                }
                assertThat(summary.path("seatCount").asInt()).isEqualTo(detail.path("seats").size());
            }
            var newer = purchase(alice, 1, true);
            jdbc.update(
                    "UPDATE booking.confirmed_booking SET confirmed_at='9001-01-01T00:00:00Z' WHERE" + " id=?",
                    newer.booking());
            var next = tree(alice.get("/api/v1/bookings?limit=100&cursor=" + page.path("nextCursor").asText()));
            assertThat(next.path("items").get(0).path("id").asText()).isEqualTo(expected.get(2).toString());
            for (var item : next.path("items")) {
                assertThat(item.path("id").asText())
                        .isNotIn(
                                expected.get(0).toString(),
                                expected.get(1).toString(),
                                newer.booking().toString(),
                                other.booking().toString());
            }
            assertThat(next.path("nextCursor").isNull()).isTrue();
            // A cursor is merely a position: reusing another owner's cursor never grants their
            // data.
            var bobPage = tree(bob.get("/api/v1/bookings?cursor=" + page.path("nextCursor").asText()));
            for (var item : bobPage.path("items")) {
                assertThat(expected).doesNotContain(UUID.fromString(item.path("id").asText()));
            }
        }
    }

    @Test
    void validatesPaginationAndReturnsAnEmptyFinalPage() throws Exception {
        try (var alice = new Browser("alice")) {
            for (String query :
                    List.of(
                            "limit=0",
                            "limit=101",
                            "limit=-1",
                            "limit=abc",
                            "cursor=",
                            "cursor=bad!",
                            "cursor=" + cursor("2|2026-01-01T00:00:00Z|" + UUID.randomUUID()),
                            "cursor=" + cursor("1|invalid|" + UUID.randomUUID()),
                            "cursor=" + cursor("1|2026-01-01T00:00:00.000000001Z|" + UUID.randomUUID()),
                            "cursor=" + cursor("1|+10000-01-01T00:00:00Z|" + UUID.randomUUID()),
                            "cursor=" + "a".repeat(257))) {
                var response = alice.get("/api/v1/bookings?" + query);
                assertThat(response.statusCode()).as(query).isEqualTo(400);
                assertThat(response.headers().firstValue("Content-Type").orElse(""))
                        .startsWith("application/problem+json");
            }
            assertThat(alice.get("/api/v1/bookings/invalid").statusCode()).isEqualTo(400);
            var empty =
                    tree(
                            alice.get(
                                    "/api/v1/bookings?cursor="
                                            + cursor("1|0001-01-01T00:00:00Z|00000000-0000-0000-0000-000000000000")));
            assertThat(empty.path("items").size()).isZero();
            assertThat(empty.path("nextCursor").isNull()).isTrue();
        }
    }

    private String cursor(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private Purchase purchase(Browser browser, int seatCount, boolean confirm) throws Exception {
        UUID event = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO catalog.event_occurrence VALUES (?, 'Booking test', 'Hall',"
                        + " '2028-01-01T00:00:00Z', 'SGD')",
                event);
        var seats = new ArrayList<UUID>();
        for (int i = 0; i < seatCount; i++) {
            UUID seat = UUID.randomUUID();
            seats.add(seat);
            jdbc.update("INSERT INTO catalog.seat VALUES (?, ?, ?, ?)", event, seat, "S" + i, 10000 + i * 100);
        }
        // These tests isolate Booking-owned history reads. Workflow execution is verified in
        // InventoryWorkflowIT/CheckoutIT.
        UUID owner = jdbc.queryForObject("SELECT id FROM auth.account WHERE username=?", UUID.class, browser.username);
        UUID hold = UUID.randomUUID(),
                checkoutId = UUID.randomUUID(),
                request = UUID.randomUUID(),
                booking = confirm ? UUID.randomUUID() : null;
        String membership =
                seats.stream()
                        .sorted(Comparator.comparing(UUID::toString))
                        .map(UUID::toString)
                        .collect(java.util.stream.Collectors.joining(","));
        jdbc.update(
                "INSERT INTO booking.hold(id,owner_id,occurrence_id,idempotency_key,request_seats,created_at,expires_at) VALUES (?,?,?,?,?,clock_timestamp(),clock_timestamp()+interval '5 minutes')",
                hold,
                owner,
                event,
                UUID.randomUUID().toString(),
                membership);
        long amount = 0;
        for (int n = 0; n < seats.size(); n++) {
            jdbc.update("INSERT INTO booking.hold_seat VALUES (?,?,?)", hold, event, seats.get(n));
            amount += 10000 + n * 100;
        }
        jdbc.update(
                "INSERT INTO booking.checkout(id,owner_id,hold_id,amount_minor,currency,deadline,resolution) SELECT ?,owner_id,id,?,'SGD',expires_at,? FROM booking.hold WHERE id=?",
                checkoutId,
                amount,
                confirm ? "CONFIRMED" : "OPEN",
                hold);
        for (int n = 0; n < seats.size(); n++) {
            jdbc.update("INSERT INTO booking.checkout_seat VALUES (?,?,?)", checkoutId, seats.get(n), 10000 + n * 100);
        }
        jdbc.update(
                "INSERT INTO booking.payment_request(id,checkout_id,phase,observed_status,payment_id) VALUES (?,?,?,?,?)",
                request,
                checkoutId,
                confirm ? "DONE" : "HANDOFF",
                confirm ? "SUCCEEDED" : null,
                confirm ? UUID.randomUUID() : null);
        jdbc.update("UPDATE booking.checkout SET current_request_id=? WHERE id=?", request, checkoutId);
        if (confirm) {
            jdbc.update(
                    "INSERT INTO booking.confirmed_booking(id,checkout_id,hold_id,occurrence_id) VALUES (?,?,?,?)",
                    booking,
                    checkoutId,
                    hold,
                    event);
            for (var seat : seats) {
                jdbc.update("INSERT INTO booking.booked_seat VALUES (?,?,?)", booking, event, seat);
            }
        }
        return new Purchase(event, hold, checkoutId, booking);
    }

    private record Purchase(UUID event, UUID hold, UUID checkout, UUID booking) {}

    private JsonNode tree(HttpResponse<String> response) {
        return json.readTree(response.body());
    }

    private final class Browser implements AutoCloseable {
        final HttpClient client =
                HttpClient.newBuilder().cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL)).build();
        String csrf;
        final String username;

        Browser(String user) throws Exception {
            this.username = user;
            csrf = tree(get("/api/v1/auth/csrf")).path("token").asText();
            if (user != null) {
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
            return client.send(HttpRequest.newBuilder(uri(path)).GET().build(), HttpResponse.BodyHandlers.ofString());
        }

        HttpResponse<String> post(String path, Object body) throws Exception {
            return client.send(
                    HttpRequest.newBuilder(uri(path))
                            .header("Content-Type", "application/json")
                            .header("X-CSRF-TOKEN", csrf)
                            .header("Idempotency-Key", UUID.randomUUID().toString())
                            .POST(HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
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
