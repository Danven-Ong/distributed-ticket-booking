package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.platform.redis.RedisServer;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.*;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.*;

import tools.jackson.databind.*;

import java.net.*;
import java.net.http.*;
import java.time.Duration;
import java.util.*;

/** Limits as a customer meets them: the 429 answer, what is never limited, whose address counts, and a lost Redis. */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "rate-limit.enabled=true",
            "rate-limit.holds-per-customer.requests=3",
            "rate-limit.holds-overall.requests=1000",
            "rate-limit.logins.requests=3"
        })
class RateLimitIT {
    static final RedisServer REDIS = new RedisServer();

    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry registry) {
        REDIS.start();
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        // A busy machine must not make a count be skipped; RateLimiterIT covers a Redis that does not answer.
        registry.add("rate-limit.timeout", () -> "5s");
    }

    @LocalServerPort int port;
    @Autowired ObjectMapper json;
    @Autowired StringRedisTemplate redis;
    @Autowired LettuceConnectionFactory shared;
    @Autowired @Qualifier("rateLimit") LettuceConnectionFactory limiting;

    @BeforeEach
    void forgetEarlierRequests() {
        redis.delete(redis.keys("rate:*"));
    }

    @AfterAll
    static void stop() {
        REDIS.stop();
    }

    @Test
    void theLimiterWaitsLongerForRedisThanTheCacheDoes() {
        assertThat(redis.getConnectionFactory()).isSameAs(shared);
        assertThat(shared.getTimeout()).isEqualTo(100);
        assertThat(limiting.getTimeout()).isEqualTo(5000);
        assertThat(limiting.getClientConfiguration().getClientOptions().orElseThrow().getSocketOptions().getConnectTimeout())
                .isEqualTo(Duration.ofSeconds(5));
    }

    @Test
    void refusesTooManyHoldsButNeverTheRestOfAPurchase() throws Exception {
        try (var alice = new Browser();
                var bob = new Browser()) {
            assertThat(alice.login("alice", "demo-password", null).statusCode()).isEqualTo(200);
            assertThat(bob.login("bob", "demo-password", null).statusCode()).isEqualTo(200);
            for (int i = 0; i < 3; i++) {
                assertThat(alice.hold().statusCode()).as("allowed, then no such event").isEqualTo(404);
            }
            var refused = alice.hold();
            assertThat(refused.statusCode()).isEqualTo(429);
            assertThat(refused.headers().firstValue("Content-Type").orElseThrow()).startsWith("application/problem+json");
            assertThat(refused.headers().firstValue("Cache-Control")).contains("no-store");
            assertThat(refused.headers().firstValue("X-Request-ID")).isPresent();
            assertThat(Long.parseLong(refused.headers().firstValue("Retry-After").orElseThrow())).isBetween(1L, 20L);
            var problem = json.readTree(refused.body());
            assertThat(problem.path("status").asInt()).isEqualTo(429);
            assertThat(problem.path("title").asText()).isEqualTo("Too Many Requests");
            assertThat(problem.path("detail").asText()).startsWith("Too many attempts. Nothing was saved");

            for (int i = 0; i < 5; i++) {
                String missing = UUID.randomUUID().toString();
                assertThat(alice.post("/api/v1/checkouts", Map.of("holdId", missing)).statusCode()).isEqualTo(404);
                assertThat(alice.post("/api/v1/bookings/" + missing + "/cancellation", Map.of()).statusCode())
                        .isEqualTo(404);
                assertThat(alice.get("/api/v1/holds/" + missing).statusCode()).isEqualTo(404);
                assertThat(alice.get("/api/v1/events").statusCode()).isEqualTo(200);
            }
            assertThat(bob.hold().statusCode()).as("another customer").isEqualTo(404);
        }
    }

    @Test
    void aRequestWithoutASessionOrTokenIsAnsweredBySecurityAndNotCounted() throws Exception {
        try (var anonymous = new Browser()) {
            for (int i = 0; i < 5; i++) {
                assertThat(anonymous.hold().statusCode()).isEqualTo(401);
            }
            anonymous.csrf = "wrong";
            for (int i = 0; i < 5; i++) {
                assertThat(anonymous.hold().statusCode()).isEqualTo(403);
            }
        }
        assertThat(redis.keys("rate:*")).isEmpty();
    }

    @Test
    void refusesGuessingOnePasswordWithoutLockingTheOwnerOutElsewhere() throws Exception {
        try (var guesser = new Browser();
                var owner = new Browser()) {
            for (String name : List.of("alice", " alice", "alice ")) {
                assertThat(guesser.login(name, "wrong", "203.0.113.7").statusCode()).isEqualTo(401);
            }
            var refused = guesser.login("alice", "demo-password", "203.0.113.7");
            assertThat(refused.statusCode()).as("even the right password has to wait").isEqualTo(429);
            assertThat(refused.headers().firstValue("Retry-After")).isPresent();
            assertThat(owner.login("alice", "demo-password", "203.0.113.8").statusCode()).isEqualTo(200);
        }
    }

    final class Browser implements AutoCloseable {
        final HttpClient client =
                HttpClient.newBuilder().cookieHandler(new CookieManager(null, CookiePolicy.ACCEPT_ALL)).build();
        String csrf;

        Browser() throws Exception {
            renew();
        }

        void renew() throws Exception {
            csrf = json.readTree(get("/api/v1/auth/csrf").body()).path("token").asText();
        }

        /** The address stands for the one Nginx writes; this test's own connection is from a trusted private address. */
        HttpResponse<String> login(String username, String password, String address) throws Exception {
            var request =
                    HttpRequest.newBuilder(uri("/api/v1/auth/login"))
                            .header("Content-Type", "application/x-www-form-urlencoded")
                            .header("X-CSRF-TOKEN", csrf)
                            .POST(
                                    HttpRequest.BodyPublishers.ofString(
                                            "username="
                                                    + URLEncoder.encode(
                                                            username, java.nio.charset.StandardCharsets.UTF_8)
                                                    + "&password="
                                                    + password));
            if (address != null) {
                request.header("X-Forwarded-For", address);
            }
            var response = client.send(request.build(), HttpResponse.BodyHandlers.ofString());
            renew();
            return response;
        }

        HttpResponse<String> hold() throws Exception {
            return post(
                    "/api/v1/holds",
                    Map.of(
                            "occurrenceId",
                            UUID.randomUUID().toString(),
                            "seatIds",
                            List.of(UUID.randomUUID().toString())));
        }

        HttpResponse<String> get(String path) throws Exception {
            return client.send(HttpRequest.newBuilder(uri(path)).build(), HttpResponse.BodyHandlers.ofString());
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
            return URI.create("http://127.0.0.1:" + port + path);
        }

        @Override
        public void close() {
            client.close();
        }
    }
}
