package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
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
import java.util.stream.IntStream;

import javax.sql.DataSource;

/** Exercises real HTTP, authentication, two app pools and PostgreSQL; never substitutes an in-memory database. */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ReservationIT {
    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;
    @Autowired DataSource dataSource;
    ConfigurableApplicationContext second;
    int secondPort;
    final List<UUID> testEvents = new ArrayList<>();

    @BeforeAll
    void startSecondInstance() throws Exception {
        try (var connection = dataSource.getConnection()) {
            var application = new SpringApplication(TicketBookingApplication.class);
            second =
                    application.run(
                            "--spring.profiles.active=demo",
                            "--server.port=0",
                            "--spring.datasource.url=" + connection.getMetaData().getURL(),
                            "--spring.datasource.username=" + connection.getMetaData().getUserName(),
                            "--spring.datasource.password=test");
            secondPort = ((WebServerApplicationContext) second).getWebServer().getPort();
        }
    }

    @AfterAll
    void stopSecondInstance() {
        if (second != null) {
            second.close();
        }
    }

    @AfterEach
    void removeTestEvents() {
        for (UUID id : testEvents) {
            jdbc.update("DELETE FROM booking.seat_inventory WHERE occurrence_id=?", id);
            jdbc.update("DELETE FROM booking.hold_seat WHERE occurrence_id=?", id);
            jdbc.update("DELETE FROM booking.hold WHERE occurrence_id=?", id);
            jdbc.update("DELETE FROM catalog.seat WHERE occurrence_id=?", id);
            jdbc.update("DELETE FROM catalog.event_occurrence WHERE id=?", id);
        }
        testEvents.clear();
    }

    @Test
    void createsOwnedHoldWithDatabaseDeadlineAndReplaysAcrossInstances() throws Exception {
        var event = event(2);
        try (var alice = new Browser("alice", port);
                var replica = new Browser("alice", secondPort);
                var bob = new Browser("bob", secondPort)) {
            String key = key();
            var first = alice.create(event, event.seats, key);
            assertThat(first.statusCode()).isEqualTo(201);
            var hold = tree(first);
            String id = hold.get("id").asText();
            assertThat(first.headers().firstValue("Location")).contains("/api/v1/holds/" + id);
            assertThat(first.headers().firstValue("Cache-Control")).contains("no-store");
            assertThat(hold.get("status").asText()).isEqualTo("ACTIVE");
            assertThat(
                            Duration.between(
                                    Instant.parse(hold.get("createdAt").asText()),
                                    Instant.parse(hold.get("expiresAt").asText())))
                    .isEqualTo(Duration.ofMinutes(5));
            var reversed = new ArrayList<>(event.seats);
            Collections.reverse(reversed);
            var replay = replica.create(event, reversed, key);
            assertThat(replay.statusCode()).isEqualTo(200);
            assertThat(tree(replay)).isEqualTo(hold);
            assertThat(replica.get(id).statusCode()).isEqualTo(200);
            assertThat(bob.get(id).statusCode()).isEqualTo(404);
            assertThat(bob.release(id).statusCode()).isEqualTo(404);
            assertThat(alice.create(event, List.of(event.seats.getFirst()), key).statusCode()).isEqualTo(409);
            assertThat(alice.release(id).statusCode()).isEqualTo(204);
            assertThat(replica.release(id).statusCode()).isEqualTo(204);
            assertThat(tree(replica.create(event, event.seats, key)).get("status").asText()).isEqualTo("RELEASED");
            // The key namespace belongs to the account, not to a shared global namespace.
            assertThat(bob.create(event, event.seats, key).statusCode()).isEqualTo(201);
        }
    }

    @Test
    void validatesInputAndRequiresAuthenticationAndCsrf() throws Exception {
        var event = event(7);
        try (var anonymous = new Browser(null, port);
                var alice = new Browser("alice", port)) {
            assertThat(anonymous.get(UUID.randomUUID().toString()).statusCode()).isEqualTo(401);
            assertThat(anonymous.create(event, List.of(event.seats.getFirst()), key()).statusCode()).isEqualTo(401);
            var valid = body(event, List.of(event.seats.getFirst()));
            assertThat(alice.send("POST", "/api/v1/holds", valid, key(), false).statusCode()).isEqualTo(403);
            assertThat(alice.send("POST", "/api/v1/holds", valid, null, true).statusCode()).isEqualTo(400);
            assertThat(alice.create(event, List.of(), key()).statusCode()).isEqualTo(400);
            assertThat(alice.create(event, event.seats, key()).statusCode()).isEqualTo(400);
            assertThat(alice.create(event, List.of(event.seats.getFirst(), event.seats.getFirst()), key()).statusCode())
                    .isEqualTo(400);
            assertThat(alice.create(event, List.of(event.seats.getFirst()), "bad key").statusCode()).isEqualTo(400);
            assertThat(alice.create(event, List.of(UUID.randomUUID()), key()).statusCode()).isEqualTo(404);
            assertThat(
                            alice.send(
                                            "POST",
                                            "/api/v1/holds",
                                            "{\"occurrenceId\":\"" + event.id + "\",\"seatIds\":[null]}",
                                            key(),
                                            true)
                                    .statusCode())
                    .isEqualTo(400);
            assertThat(alice.get("not-a-uuid").statusCode()).isEqualTo(400);
            assertThat(alice.release(UUID.randomUUID().toString()).statusCode()).isEqualTo(404);
        }
    }

    @Test
    void conflictAndMissingSeatRollBackEveryChangeAndDoNotConsumeKey() throws Exception {
        var event = event(3);
        try (var alice = new Browser("alice", port);
                var bob = new Browser("bob", secondPort)) {
            String occupied = tree(alice.create(event, List.of(event.seats.get(1)), key())).get("id").asText();
            String retryKey = key();
            assertThat(bob.create(event, event.seats, retryKey).statusCode()).isEqualTo(409);
            assertThat(ownedSeats(event)).isEqualTo(1);
            assertThat(keyCount(retryKey)).isZero();
            String missingKey = key();
            assertThat(bob.create(event, List.of(event.seats.getFirst(), UUID.randomUUID()), missingKey).statusCode())
                    .isEqualTo(404);
            assertThat(ownedSeats(event)).isEqualTo(1);
            assertThat(keyCount(missingKey)).isZero();
            assertThat(alice.release(occupied).statusCode()).isEqualTo(204);
            assertThat(bob.create(event, event.seats, retryKey).statusCode()).isEqualTo(201);
            assertThat(ownedSeats(event)).isEqualTo(3);
        }
    }

    @Test
    void expiryReclaimsSeatsAndStaleReleaseCannotEraseReplacement() throws Exception {
        var event = event(2);
        try (var alice = new Browser("alice", port);
                var bob = new Browser("bob", secondPort)) {
            String originalKey = key();
            String old = tree(alice.create(event, event.seats, originalKey)).get("id").asText();
            expire(old);
            assertThat(tree(alice.get(old)).get("status").asText()).isEqualTo("EXPIRED");
            var replay = alice.create(event, event.seats, originalKey);
            assertThat(replay.statusCode()).isEqualTo(200);
            assertThat(tree(replay).get("id").asText()).isEqualTo(old);
            assertThat(tree(replay).get("status").asText()).isEqualTo("EXPIRED");
            String replacement = tree(bob.create(event, event.seats, key())).get("id").asText();
            assertThat(alice.release(old).statusCode()).isEqualTo(204);
            assertThat(alice.release(old).statusCode()).isEqualTo(204);
            assertThat(ownedSeats(event)).isEqualTo(2);
            assertThat(
                            jdbc.queryForObject(
                                    "SELECT count(*) FROM booking.seat_inventory WHERE hold_id=?",
                                    Integer.class,
                                    UUID.fromString(replacement)))
                    .isEqualTo(2);
            assertThat(tree(bob.get(replacement)).get("status").asText()).isEqualTo("ACTIVE");
            assertThat(tree(alice.get(old)).get("status").asText()).isEqualTo("EXPIRED");
        }
    }

    @Test
    void eventStartBoundsDeadlineAndStartedEventsCannotBeHeld() throws Exception {
        var event = event(1);
        jdbc.update(
                "UPDATE catalog.event_occurrence SET starts_at=clock_timestamp()+interval '2 minutes' WHERE id=?",
                event.id);
        try (var alice = new Browser("alice", port)) {
            var hold = tree(alice.create(event, event.seats, key()));
            var start =
                    jdbc.queryForObject(
                            "SELECT starts_at FROM catalog.event_occurrence WHERE id=?",
                            OffsetDateTime.class,
                            event.id);
            assertThat(Instant.parse(hold.get("expiresAt").asText())).isEqualTo(start.toInstant());
            alice.release(hold.get("id").asText());
            jdbc.update(
                    "UPDATE catalog.event_occurrence SET starts_at=clock_timestamp()-interval '1 minute' WHERE id=?",
                    event.id);
            String key = key();
            assertThat(alice.create(event, event.seats, key).statusCode()).isEqualTo(409);
            assertThat(keyCount(key)).isZero();
        }
    }

    @Test
    void healthyContentionThroughTwoInstancesProducesExactlyOneWinner() throws Exception {
        var event = event(1);
        var outcomes = cohort(event, 12, false, false);
        assertThat(outcomes.stream().filter(o -> o.status == 201).count()).isEqualTo(1);
        assertThat(outcomes.stream().filter(o -> o.status == 409).count()).isEqualTo(11);
        assertThat(ownedSeats(event)).isEqualTo(1);
        assertThat(
                        jdbc.queryForObject(
                                "SELECT count(*) FROM booking.hold WHERE occurrence_id=?", Integer.class, event.id))
                .isEqualTo(1);
    }

    @Test
    void concurrentIdenticalKeysReturnOneDurableHoldAcrossInstances() throws Exception {
        var event = event(2);
        var outcomes = cohort(event, 8, true, false);
        assertThat(outcomes.stream().filter(o -> o.status == 201).count()).isEqualTo(1);
        assertThat(outcomes.stream().filter(o -> o.status == 200).count()).isEqualTo(7);
        assertThat(outcomes.stream().map(o -> o.id).distinct().count()).isEqualTo(1);
        assertThat(ownedSeats(event)).isEqualTo(2);
    }

    @Test
    void overlappingRequestsInReversedOrderNeverPartiallyAllocate() throws Exception {
        var event = event(3);
        try (var alice = new Browser("alice", port);
                var bob = new Browser("bob", secondPort);
                var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var gate = new CountDownLatch(1);
            var a =
                    executor.submit(
                            () -> {
                                gate.await();
                                return alice.create(event, List.of(event.seats.get(0), event.seats.get(1)), key());
                            });
            var b =
                    executor.submit(
                            () -> {
                                gate.await();
                                return bob.create(event, List.of(event.seats.get(2), event.seats.get(1)), key());
                            });
            gate.countDown();
            assertThat(List.of(a.get(15, TimeUnit.SECONDS).statusCode(), b.get(15, TimeUnit.SECONDS).statusCode()))
                    .containsExactlyInAnyOrder(201, 409);
            assertThat(ownedSeats(event)).isEqualTo(2);
        }
    }

    @Test
    void lockTimeoutRollsBackAndSameKeyCanRetryAfterBlockerLeaves() throws Exception {
        var event = event(1);
        initialize(event);
        String key = key();
        try (var alice = new Browser("alice", port)) {
            try (var blocker = dataSource.getConnection()) {
                blocker.setAutoCommit(false);
                try (var statement =
                        blocker.prepareStatement(
                                "SELECT * FROM booking.seat_inventory WHERE occurrence_id=? FOR UPDATE")) {
                    statement.setObject(1, event.id);
                    statement.executeQuery().close();
                }
                var response = alice.create(event, event.seats, key);
                assertThat(response.statusCode()).isEqualTo(503);
                assertThat(response.headers().firstValue("Retry-After")).contains("1");
                assertThat(response.headers().firstValue("X-Request-ID")).isPresent();
                assertThat(keyCount(key)).isZero();
                assertThat(ownedSeats(event)).isZero();
                blocker.rollback();
            }
            assertThat(alice.create(event, event.seats, key).statusCode()).isEqualTo(201);
        }
    }

    @Test
    void allocationUsesTimeAfterWaitingForInventoryLock() throws Exception {
        var event = event(1);
        initialize(event);
        try (var alice = new Browser("alice", port);
                var blocker = dataSource.getConnection();
                var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            blocker.setAutoCommit(false);
            try (var statement =
                    blocker.prepareStatement("SELECT * FROM booking.seat_inventory WHERE occurrence_id=? FOR UPDATE")) {
                statement.setObject(1, event.id);
                statement.executeQuery().close();
            }
            var pending = executor.submit(() -> alice.create(event, event.seats, key()));
            // Observe a real lock wait rather than assuming a thread sleep reached the query.
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            boolean waiting = false;
            while (System.nanoTime() < deadline) {
                waiting =
                        jdbc.queryForObject(
                                """
                        SELECT count(*) > 0 FROM pg_stat_activity
                        WHERE datname=current_database() AND wait_event_type='Lock'
                          AND query LIKE '%ORDER BY i.seat_id FOR UPDATE OF i%'
                        """,
                                Boolean.class);
                if (waiting) {
                    break;
                }
                Thread.sleep(10);
            }
            assertThat(waiting).isTrue();
            var releaseTime = jdbc.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
            blocker.rollback();
            var response = pending.get(10, TimeUnit.SECONDS);
            assertThat(response.statusCode()).isEqualTo(201);
            assertThat(Instant.parse(tree(response).get("createdAt").asText())).isAfterOrEqualTo(releaseTime);
        }
    }

    @Test
    void expiryAndReleaseRacingAllocationPreserveCurrentOwner() throws Exception {
        try (var alice = new Browser("alice", port);
                var bob = new Browser("bob", secondPort);
                var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int iteration = 0; iteration < 10; iteration++) {
                var event = event(2);
                String old = tree(alice.create(event, event.seats, key())).get("id").asText();
                expire(old);
                var gate = new CountDownLatch(1);
                var release =
                        executor.submit(
                                () -> {
                                    gate.await();
                                    return alice.release(old);
                                });
                var allocate =
                        executor.submit(
                                () -> {
                                    gate.await();
                                    return bob.create(event, event.seats, key());
                                });
                gate.countDown();
                assertThat(release.get(15, TimeUnit.SECONDS).statusCode()).isEqualTo(204);
                var won = allocate.get(15, TimeUnit.SECONDS);
                assertThat(won.statusCode()).isEqualTo(201);
                UUID winner = UUID.fromString(tree(won).get("id").asText());
                assertThat(
                                jdbc.queryForObject(
                                        "SELECT count(*) FROM booking.seat_inventory WHERE occurrence_id=? AND hold_id=?",
                                        Integer.class,
                                        event.id,
                                        winner))
                        .isEqualTo(2);
            }
        }
    }

    @Test
    void databaseRejectsInventoryPointerToHoldWithoutSeatMembership() throws Exception {
        var event = event(2);
        try (var alice = new Browser("alice", port)) {
            UUID hold =
                    UUID.fromString(
                            tree(alice.create(event, List.of(event.seats.getFirst()), key())).get("id").asText());
            initialize(event);
            assertThatThrownBy(
                            () ->
                                    jdbc.update(
                                            "UPDATE booking.seat_inventory SET hold_id=? WHERE occurrence_id=? AND seat_id=?",
                                            hold,
                                            event.id,
                                            event.seats.getLast()))
                    .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        }
    }

    @Test
    void retrySurvivesAppRestartAndBodyCannotChooseOwner() throws Exception {
        var event = event(1);
        String key = key();
        String id;
        try (var alice = new Browser("alice", secondPort);
                var bob = new Browser("bob", port)) {
            var payload = new LinkedHashMap<String, Object>();
            payload.put("occurrenceId", event.id);
            payload.put("seatIds", event.seats);
            payload.put("userId", "00000000-0000-0000-0000-000000000102");
            var response = alice.send("POST", "/api/v1/holds", json.writeValueAsString(payload), key, true);
            assertThat(response.statusCode()).isEqualTo(201);
            id = tree(response).get("id").asText();
            assertThat(bob.get(id).statusCode()).isEqualTo(404);
        }
        second.close();
        startSecondInstance();
        try (var alice = new Browser("alice", secondPort)) {
            var replay = alice.create(event, event.seats, key);
            assertThat(replay.statusCode()).isEqualTo(200);
            assertThat(tree(replay).get("id").asText()).isEqualTo(id);
        }
    }

    /** Opt-in reproducible baseline; HTTP latency excludes login and includes allocation/database waits. */
    @Test
    @EnabledIfSystemProperty(named = "reservation.benchmark", matches = "true")
    void measureHotAndDistinctSeats() throws Exception {
        for (boolean distinct : List.of(false, true)) {
            var event = event(distinct ? 24 : 1);
            initialize(event);
            var outcomes = cohort(event, 24, false, distinct);
            long successes = outcomes.stream().filter(o -> o.status == 201).count();
            long conflicts = outcomes.stream().filter(o -> o.status == 409).count();
            assertThat(successes).isEqualTo(distinct ? 24 : 1);
            assertThat(successes + conflicts).isEqualTo(24);
            assertThat(ownedSeats(event)).isEqualTo(distinct ? 24 : 1);
            var latencies = outcomes.stream().mapToLong(o -> o.nanos).sorted().toArray();
            long elapsed =
                    outcomes.stream().mapToLong(o -> o.ended).max().orElseThrow()
                            - outcomes.stream().mapToLong(o -> o.started).min().orElseThrow();
            System.out.printf(
                    Locale.ROOT,
                    "RESERVATION_BASELINE workload=%s replicas=2 requests=24 concurrency=24 successes=%d conflicts=%d errors=%d wallMs=%.2f successPerSec=%.2f p50Ms=%.2f p95Ms=%.2f p99Ms=%.2f%n",
                    distinct ? "distinct" : "hot",
                    successes,
                    conflicts,
                    24 - successes - conflicts,
                    elapsed / 1e6,
                    successes * 1e9 / elapsed,
                    percentile(latencies, .5) / 1e6,
                    percentile(latencies, .95) / 1e6,
                    percentile(latencies, .99) / 1e6);
            for (int status : List.of(201, 409)) {
                var byStatus =
                        outcomes.stream().filter(o -> o.status == status).mapToLong(o -> o.nanos).sorted().toArray();
                if (byStatus.length > 0) {
                    System.out.printf(
                            Locale.ROOT,
                            "RESERVATION_LATENCY workload=%s status=%d count=%d p50Ms=%.2f p95Ms=%.2f p99Ms=%.2f%n",
                            distinct ? "distinct" : "hot",
                            status,
                            byStatus.length,
                            percentile(byStatus, .5) / 1e6,
                            percentile(byStatus, .95) / 1e6,
                            percentile(byStatus, .99) / 1e6);
                }
            }
        }
    }

    private List<Outcome> cohort(Event event, int count, boolean sameKey, boolean distinct) throws Exception {
        var browsers = new ArrayList<Browser>();
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < count; i++) {
                browsers.add(new Browser("alice", i % 2 == 0 ? port : secondPort));
            }
            var gate = new CountDownLatch(1);
            String sharedKey = key();
            var futures = new ArrayList<Future<Outcome>>();
            for (int i = 0; i < count; i++) {
                Browser browser = browsers.get(i);
                var seats = distinct ? List.of(event.seats.get(i)) : event.seats;
                String requestKey = sameKey ? sharedKey : key();
                futures.add(
                        executor.submit(
                                () -> {
                                    gate.await();
                                    long before = System.nanoTime();
                                    var response = browser.create(event, seats, requestKey);
                                    long after = System.nanoTime();
                                    var parsed = tree(response);
                                    return new Outcome(
                                            response.statusCode(),
                                            parsed.has("id") ? parsed.get("id").asText() : "",
                                            after - before,
                                            before,
                                            after);
                                }));
            }
            gate.countDown();
            var outcomes = new ArrayList<Outcome>();
            for (var future : futures) {
                outcomes.add(future.get(30, TimeUnit.SECONDS));
            }
            return outcomes;
        } finally {
            browsers.forEach(Browser::close);
        }
    }

    private static long percentile(long[] values, double fraction) {
        return values[(int) Math.ceil(values.length * fraction) - 1];
    }

    private record Outcome(int status, String id, long nanos, long started, long ended) {}

    private record Event(UUID id, List<UUID> seats) {}

    private Event event(int count) {
        UUID id = UUID.randomUUID();
        testEvents.add(id);
        jdbc.update(
                "INSERT INTO catalog.event_occurrence(id,title,venue,starts_at,currency) VALUES (?,'Reservation test','Hall',clock_timestamp()+interval '1 day','SGD')",
                id);
        var seats = IntStream.range(0, count).mapToObj(i -> UUID.randomUUID()).toList();
        for (int i = 0; i < count; i++) {
            jdbc.update(
                    "INSERT INTO catalog.seat(occurrence_id,id,label,price_minor) VALUES (?,?,?,10000)",
                    id,
                    seats.get(i),
                    "S" + i);
        }
        return new Event(id, seats);
    }

    private void initialize(Event event) {
        jdbc.update(
                "INSERT INTO booking.seat_inventory(occurrence_id,seat_id) SELECT occurrence_id,id FROM catalog.seat WHERE occurrence_id=? ON CONFLICT DO NOTHING",
                event.id);
    }

    private void expire(String id) {
        jdbc.update(
                "UPDATE booking.hold SET created_at=clock_timestamp()-interval '6 minutes', expires_at=clock_timestamp()-interval '1 minute' WHERE id=?",
                UUID.fromString(id));
    }

    private int ownedSeats(Event event) {
        return jdbc.queryForObject(
                "SELECT count(*) FROM booking.seat_inventory WHERE occurrence_id=? AND hold_id IS NOT NULL",
                Integer.class,
                event.id);
    }

    private int keyCount(String key) {
        return jdbc.queryForObject("SELECT count(*) FROM booking.hold WHERE idempotency_key=?", Integer.class, key);
    }

    private String key() {
        return UUID.randomUUID().toString();
    }

    private JsonNode tree(HttpResponse<String> response) {
        return json.readTree(response.body());
    }

    private String body(Event event, List<UUID> seats) {
        return json.writeValueAsString(Map.of("occurrenceId", event.id, "seatIds", seats));
    }

    private final class Browser implements AutoCloseable {
        final HttpClient client =
                HttpClient.newBuilder()
                        .cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL))
                        .connectTimeout(Duration.ofSeconds(5))
                        .build();
        final int targetPort;
        String csrf;

        Browser(String user, int targetPort) throws Exception {
            this.targetPort = targetPort;
            csrf = tree(send("GET", "/api/v1/auth/csrf", "", null, false)).get("token").asText();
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
                csrf = tree(send("GET", "/api/v1/auth/csrf", "", null, false)).get("token").asText();
            }
        }

        HttpResponse<String> create(Event event, List<UUID> seats, String key) throws Exception {
            return send("POST", "/api/v1/holds", body(event, seats), key, true);
        }

        HttpResponse<String> get(String id) throws Exception {
            return send("GET", "/api/v1/holds/" + id, "", null, false);
        }

        HttpResponse<String> release(String id) throws Exception {
            return send("DELETE", "/api/v1/holds/" + id, "", null, true);
        }

        HttpResponse<String> send(String method, String path, String body, String key, boolean token) throws Exception {
            var request =
                    HttpRequest.newBuilder(uri(path))
                            .timeout(Duration.ofSeconds(15))
                            .header("Content-Type", "application/json");
            if (key != null) {
                request.header("Idempotency-Key", key);
            }
            if (token) {
                request.header("X-CSRF-TOKEN", csrf);
            }
            return client.send(
                    request.method(method, HttpRequest.BodyPublishers.ofString(body)).build(),
                    HttpResponse.BodyHandlers.ofString());
        }

        URI uri(String path) {
            return URI.create("http://localhost:" + targetPort + path);
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
