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
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

import javax.sql.DataSource;

/** Real HTTP/session and PostgreSQL reads over bookings produced by the existing confirmation transaction. */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "payment.worker.enabled=false")
class CancellationIT {
    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired CheckoutService checkouts;
    @Autowired DataSource source;

    @Test
    void authenticatesOwnerChecksCsrfAndValidatesKeysWithoutDisclosingBookings() throws Exception {
        try (var alice = new Browser("alice");
                var bob = new Browser("bob");
                var anonymous = new Browser(null)) {
            var p = purchase(alice, 2, true);
            String route = "/api/v1/bookings/" + p.booking() + "/cancellation";
            assertThat(anonymous.cancel(p.booking(), "anonymous").statusCode()).isEqualTo(401);
            assertThat(alice.send(route, null, "csrf", false).statusCode()).isEqualTo(403);
            assertThat(alice.send(route, null, null, true).statusCode()).isEqualTo(400);
            assertThat(alice.cancel(p.booking(), "bad key").statusCode()).isEqualTo(400);
            assertThat(alice.send("/api/v1/bookings/invalid/cancellation", null, "valid", true).statusCode())
                    .isEqualTo(400);
            var foreign = bob.cancel(p.booking(), "foreign");
            var missing = bob.cancel(UUID.randomUUID(), "missing");
            assertThat(foreign.statusCode()).isEqualTo(404);
            assertThat(tree(foreign).path("detail")).isEqualTo(tree(missing).path("detail"));
            assertThat(count("booking.cancellation", "booking_id", p.booking())).isZero();
            assertThat(count("booking.seat_inventory", "booking_id", p.booking())).isEqualTo(2);
        }
    }

    @Test
    void concurrentKeysConvergeAndSeatsCanBeHeldAndConfirmedAgainWithHistoryPreserved() throws Exception {
        try (var alice = new Browser("alice");
                var otherAlice = new Browser("alice");
                var bob = new Browser("bob");
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var p = purchase(alice, 2, true);
            UUID request = request(p);
            var stale = checkouts.work(request);
            String shared = UUID.randomUUID().toString();
            var gate = new CountDownLatch(1);
            var futures = new ArrayList<Future<HttpResponse<String>>>();
            for (int i = 0; i < 8; i++) {
                final int n = i;
                futures.add(
                        pool.submit(
                                () -> {
                                    gate.await();
                                    return (n % 2 == 0 ? alice : otherAlice)
                                            .cancel(p.booking(), n < 4 ? shared : "independent-" + n);
                                }));
            }
            gate.countDown();
            var responses = new ArrayList<HttpResponse<String>>();
            for (var f : futures) {
                responses.add(f.get(15, TimeUnit.SECONDS));
            }
            assertThat(responses.stream().filter(r -> r.statusCode() == 202).count()).isEqualTo(1);
            assertThat(responses)
                    .allSatisfy(
                            r -> {
                                assertThat(r.statusCode()).isIn(200, 202);
                                assertThat(r.headers().firstValue("Cache-Control")).contains("no-store");
                            });
            assertThat(responses.stream().map(r -> tree(r).path("id").asText()).distinct()).hasSize(1);
            assertThat(count("booking.cancellation", "booking_id", p.booking())).isEqualTo(1);
            assertThat(count("booking.seat_inventory", "booking_id", p.booking())).isZero();
            for (var seat : tree(alice.get("/api/v1/events/" + p.event() + "/availability")).path("seats")) {
                assertThat(seat.path("status").asText()).isEqualTo("AVAILABLE");
            }
            assertThat(tree(alice.get("/api/v1/holds/" + p.hold())).path("status").asText()).isEqualTo("CANCELLED");
            assertThat(tree(alice.get("/api/v1/checkouts/" + p.checkout())).path("status").asText())
                    .isEqualTo("CANCELLED");
            var replacement = reholdAndConfirm(bob, p);
            // Old completion, transport failure and rejection must not touch the reopened generation.
            jdbc.update(
                    "UPDATE booking.payment_request SET phase_started_at=clock_timestamp()-interval '3 minutes' WHERE id=?",
                    request);
            checkouts.apply(stale, observation(stale, "SUCCEEDED", 999), false);
            checkouts.apply(stale, null, false);
            checkouts.apply(stale, null, true);
            assertThat(checkouts.work(request).attention()).isFalse();
            assertThat(count("booking.seat_inventory", "booking_id", replacement)).isEqualTo(2);
            assertThat(count("booking.booked_seat", "occurrence_id", p.event())).isEqualTo(4);
            var detail = tree(alice.get("/api/v1/bookings/" + p.booking()));
            assertThat(detail.path("status").asText()).isEqualTo("CANCELLED");
            assertThat(detail.path("seats").size()).isEqualTo(2);
            assertThat(detail.path("amountMinor").asLong()).isEqualTo(20100);
            var page = tree(alice.get("/api/v1/bookings?limit=100"));
            assertThat(page.path("items"))
                    .anySatisfy(
                            item -> {
                                if (item.path("id").asText().equals(p.booking().toString())) {
                                    assertThat(item.path("status").asText()).isEqualTo("CANCELLED");
                                    assertThat(item.path("seatCount").asInt()).isEqualTo(2);
                                } else {
                                    throw new AssertionError("different booking");
                                }
                            });
            jdbc.update(
                    "UPDATE catalog.event_occurrence SET starts_at=clock_timestamp()-interval '1 second' WHERE id=?",
                    p.event());
            assertThat(alice.cancel(p.booking(), shared).statusCode()).isEqualTo(200);
            assertThat(alice.cancel(p.booking(), "after-cutoff").statusCode()).isEqualTo(200);
            var another = purchase(alice, 1, true);
            assertThat(alice.cancel(another.booking(), shared).statusCode()).isEqualTo(409);
            assertThat(count("booking.seat_inventory", "booking_id", replacement)).isEqualTo(2);
        }
    }

    @Test
    void rejectsAtOrAfterCutoffAndRechecksTimeAfterInventoryWait() throws Exception {
        try (var alice = new Browser("alice");
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var p = purchase(alice, 2, true);
            jdbc.update("UPDATE catalog.event_occurrence SET starts_at=clock_timestamp() WHERE id=?", p.event());
            assertThat(alice.cancel(p.booking(), "cutoff").statusCode()).isEqualTo(409);
            assertThat(count("booking.cancellation", "booking_id", p.booking())).isZero();
            var waitingPurchase = purchase(alice, 2, true);
            try (var blocker = source.getConnection()) {
                blocker.setAutoCommit(false);
                try (var st =
                        blocker.prepareStatement(
                                "SELECT seat_id FROM booking.seat_inventory WHERE booking_id=? FOR UPDATE")) {
                    st.setObject(1, waitingPurchase.booking());
                    st.executeQuery().close();
                }
                jdbc.update(
                        "UPDATE catalog.event_occurrence SET starts_at=clock_timestamp()+interval '1 second' WHERE id=?",
                        waitingPurchase.event());
                var response = pool.submit(() -> alice.cancel(waitingPurchase.booking(), "wait-cutoff"));
                awaitLock();
                for (var seat :
                        tree(alice.get("/api/v1/events/" + waitingPurchase.event() + "/availability")).path("seats")) {
                    assertThat(seat.path("status").asText()).isEqualTo("BOOKED");
                }
                while (jdbc.queryForObject(
                        "SELECT starts_at>clock_timestamp() FROM catalog.event_occurrence WHERE id=?",
                        Boolean.class,
                        waitingPurchase.event())) {
                    Thread.sleep(5);
                }
                blocker.commit();
                assertThat(response.get(5, TimeUnit.SECONDS).statusCode()).isEqualTo(409);
                assertThat(count("booking.seat_inventory", "booking_id", waitingPurchase.booking())).isEqualTo(2);
                assertThat(count("booking.cancellation", "booking_id", waitingPurchase.booking())).isZero();
            }
        }
    }

    @Test
    void lockTimeoutRollsBackAndSameKeyCanRetry() throws Exception {
        try (var alice = new Browser("alice");
                var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var p = purchase(alice, 2, true);
            try (var blocker = source.getConnection()) {
                blocker.setAutoCommit(false);
                try (var st =
                        blocker.prepareStatement(
                                "SELECT seat_id FROM booking.seat_inventory WHERE booking_id=? FOR UPDATE")) {
                    st.setObject(1, p.booking());
                    st.executeQuery().close();
                }
                var future = pool.submit(() -> alice.cancel(p.booking(), "busy"));
                awaitLock();
                var response = future.get(6, TimeUnit.SECONDS);
                assertThat(response.statusCode()).isEqualTo(503);
                assertThat(response.headers().firstValue("Retry-After")).contains("1");
                assertThat(count("booking.cancellation", "booking_id", p.booking())).isZero();
                assertThat(count("booking.seat_inventory", "booking_id", p.booking())).isEqualTo(2);
                blocker.commit();
            }
            assertThat(alice.cancel(p.booking(), "busy").statusCode()).isEqualTo(202);
        }
    }

    @Test
    void inconsistentAllocationCannotPartiallyCancelOrCreateRefundWork() throws Exception {
        try (var alice = new Browser("alice")) {
            var p = purchase(alice, 2, true);
            jdbc.update(
                    "UPDATE booking.seat_inventory SET booking_id=NULL WHERE occurrence_id=? AND seat_id=(SELECT seat_id FROM booking.booked_seat WHERE booking_id=? ORDER BY seat_id LIMIT 1)",
                    p.event(),
                    p.booking());
            assertThat(alice.cancel(p.booking(), "inconsistent").statusCode()).isEqualTo(409);
            assertThat(count("booking.cancellation", "booking_id", p.booking())).isZero();
            assertThat(count("booking.cancellation_request", "booking_id", p.booking())).isZero();
            assertThat(count("booking.seat_inventory", "booking_id", p.booking())).isEqualTo(1);
            assertThat(checkouts.work(request(p)).phase()).isEqualTo("DONE");
            assertThat(checkouts.work(request(p)).refundCommand()).isNull();
        }
    }

    @Test
    void exhaustedRefundStaysPendingAndReplayDoesNotResetBudgetThenResumeKeepsIdentities() throws Exception {
        try (var alice = new Browser("alice");
                var bob = new Browser("bob")) {
            var p = purchase(alice, 2, true);
            assertThat(alice.cancel(p.booking(), "recovery").statusCode()).isEqualTo(202);
            var replacement = reholdAndConfirm(bob, p);
            UUID request = request(p);
            var work = checkouts.work(request);
            jdbc.update(
                    "UPDATE booking.payment_request SET phase_started_at=clock_timestamp()-interval '3 minutes' WHERE id=?",
                    request);
            checkouts.apply(work, null, false);
            var detail = tree(alice.get("/api/v1/bookings/" + p.booking()));
            assertThat(detail.path("status").asText()).isEqualTo("CANCELLED");
            assertThat(detail.path("cancellation").path("refund").path("status").asText()).isEqualTo("PENDING");
            assertThat(detail.path("cancellation").path("refund").path("actionRequired").asBoolean()).isTrue();
            assertThat(alice.cancel(p.booking(), "replay").statusCode()).isEqualTo(200);
            assertThat(checkouts.work(request).attention()).isTrue();
            jdbc.update(
                    "UPDATE booking.payment_request SET action_required=FALSE,generation=generation+1,phase_started_at=clock_timestamp(),poll_count=0,next_poll_at=clock_timestamp() WHERE id=?",
                    request);
            checkouts.apply(work, observation(work, "REFUNDED", 2), false); // stale pre-resume work
            assertThat(checkouts.work(request).phase()).isEqualTo("REFUND");
            var resumed = checkouts.work(request);
            assertThat(resumed.payment()).isEqualTo(work.payment());
            assertThat(resumed.refundCommand()).isEqualTo(work.refundCommand());
            checkouts.apply(resumed, observation(resumed, "REFUNDED", 2), false);
            assertThat(checkouts.work(request).phase()).isEqualTo("DONE");
            var replay = tree(alice.cancel(p.booking(), "recovery"));
            assertThat(replay.path("refund").path("status").asText()).isEqualTo("REFUNDED");
            assertThat(count("booking.seat_inventory", "booking_id", replacement)).isEqualTo(2);
        }
    }

    @Test
    void refundCommandWriteFailureRollsBackCancellationAndEverySeatRelease() throws Exception {
        try (var alice = new Browser("alice")) {
            var p = purchase(alice, 3, true);
            UUID request = request(p);
            String fixture = "reject_cancellation_" + UUID.randomUUID().toString().replace("-", "");
            jdbc.execute(
                    "CREATE FUNCTION booking."
                            + fixture
                            + "() RETURNS trigger LANGUAGE plpgsql AS $body$ BEGIN IF NEW.id='"
                            + request
                            + "'::uuid AND NEW.phase='REFUND' THEN RAISE EXCEPTION 'Injected refund command failure'; END IF; RETURN NEW; END; $body$");
            jdbc.execute(
                    "CREATE TRIGGER "
                            + fixture
                            + " BEFORE UPDATE ON booking.payment_request FOR EACH ROW EXECUTE FUNCTION booking."
                            + fixture
                            + "()");
            try {
                assertThat(alice.cancel(p.booking(), "rollback").statusCode()).isEqualTo(500);
                assertThat(count("booking.cancellation", "booking_id", p.booking())).isZero();
                assertThat(count("booking.cancellation_request", "booking_id", p.booking())).isZero();
                assertThat(count("booking.seat_inventory", "booking_id", p.booking())).isEqualTo(3);
                assertThat(tree(alice.get("/api/v1/checkouts/" + p.checkout())).path("status").asText())
                        .isEqualTo("CONFIRMED");
                assertThat(checkouts.work(request).phase()).isEqualTo("DONE");
                assertThat(checkouts.work(request).refundCommand()).isNull();
            } finally {
                jdbc.execute("DROP TRIGGER " + fixture + " ON booking.payment_request");
                jdbc.execute("DROP FUNCTION booking." + fixture + "()");
            }
            assertThat(alice.cancel(p.booking(), "rollback").statusCode()).isEqualTo(202);
            assertThat(count("booking.seat_inventory", "booking_id", p.booking())).isZero();
        }
    }

    private com.danven.ticketbooking.booking.PaymentObservation observation(
            com.danven.ticketbooking.booking.PaymentCommand work, String status, long version) {
        return new PaymentObservation(
                work.checkout(),
                work.payment(),
                work.previous(),
                work.amount(),
                work.currency(),
                work.deadline(),
                status,
                version,
                false,
                UUID.randomUUID());
    }

    private UUID request(Purchase p) {
        return jdbc.queryForObject(
                "SELECT current_request_id FROM booking.checkout WHERE id=?", UUID.class, p.checkout());
    }

    private int count(String table, String column, UUID id) {
        return jdbc.queryForObject("SELECT count(*) FROM " + table + " WHERE " + column + "=?", Integer.class, id);
    }

    private void awaitLock() throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < end) {
            if (jdbc.queryForObject(
                    "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE wait_event_type='Lock' AND query LIKE '%FROM booking.seat_inventory i%')",
                    Boolean.class)) {
                return;
            }
            Thread.sleep(5);
        }
        throw new AssertionError("Cancellation did not wait on inventory");
    }

    private UUID reholdAndConfirm(Browser bob, Purchase p) throws Exception {
        var seats =
                jdbc.queryForList(
                        "SELECT seat_id FROM booking.booked_seat WHERE booking_id=?", UUID.class, p.booking());
        var hold = tree(bob.post("/api/v1/holds", Map.of("occurrenceId", p.event(), "seatIds", seats)));
        assertThat(hold.path("status").asText()).isEqualTo("ACTIVE");
        var checkout = tree(bob.post("/api/v1/checkouts", Map.of("holdId", hold.path("id").asText())));
        UUID request = UUID.fromString(checkout.path("paymentRequest").path("id").asText());
        var work = checkouts.work(request);
        checkouts.apply(
                work,
                new PaymentObservation(
                        work.checkout(),
                        UUID.randomUUID(),
                        null,
                        work.amount(),
                        work.currency(),
                        work.deadline(),
                        "SUCCEEDED",
                        1,
                        false,
                        null),
                false);
        return jdbc.queryForObject(
                "SELECT id FROM booking.confirmed_booking WHERE checkout_id=?", UUID.class, work.checkout());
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
        var holdResponse = browser.post("/api/v1/holds", Map.of("occurrenceId", event, "seatIds", seats));
        assertThat(holdResponse.statusCode()).isEqualTo(201);
        UUID hold = UUID.fromString(tree(holdResponse).path("id").asText());
        var checkoutResponse = browser.post("/api/v1/checkouts", Map.of("holdId", hold));
        assertThat(checkoutResponse.statusCode()).isEqualTo(201);
        var checkout = tree(checkoutResponse);
        UUID checkoutId = UUID.fromString(checkout.path("id").asText());
        if (!confirm) {
            return new Purchase(event, hold, checkoutId, null);
        }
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
        UUID booking =
                jdbc.queryForObject(
                        "SELECT id FROM booking.confirmed_booking WHERE checkout_id=?", UUID.class, checkoutId);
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

        Browser(String user) throws Exception {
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
            return send(path, body, UUID.randomUUID().toString(), true);
        }

        HttpResponse<String> cancel(UUID booking, String key) throws Exception {
            return send("/api/v1/bookings/" + booking + "/cancellation", null, key, true);
        }

        HttpResponse<String> send(String path, Object body, String key, boolean withCsrf) throws Exception {
            var builder =
                    HttpRequest.newBuilder(uri(path))
                            .timeout(Duration.ofSeconds(10))
                            .header("Content-Type", "application/json");
            if (key != null) {
                builder.header("Idempotency-Key", key);
            }
            if (withCsrf) {
                builder.header("X-CSRF-TOKEN", csrf);
            }
            return client.send(
                    builder.POST(
                                    body == null
                                            ? HttpRequest.BodyPublishers.noBody()
                                            : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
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
