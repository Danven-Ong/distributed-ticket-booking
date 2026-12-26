package com.danven.ticketbooking.platform.redis;

import static com.danven.ticketbooking.platform.redis.RateLimiter.Result.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.platform.redis.RateLimiter.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.*;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

/** The limiter against a real Redis: two copies, simultaneous requests, refilling, and a Redis that stops answering. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class RateLimiterIT {
    static final Limit PLENTY = new Limit(1000, Duration.ofSeconds(1));
    final RedisServer server = new RedisServer();
    final SimpleMeterRegistry metrics = new SimpleMeterRegistry();
    LettuceConnectionFactory connections;
    LettuceConnectionFactory otherConnections;

    @BeforeAll
    void start() {
        server.start();
        connections = server.connect(RedisServer.PATIENT);
        otherConnections = server.connect(RedisServer.PATIENT);
    }

    @AfterAll
    void stop() {
        connections.destroy();
        otherConnections.destroy();
        server.stop();
    }

    @BeforeEach
    void empty() {
        RedisCallback<Void> flush =
                redis -> {
                    redis.serverCommands().flushAll();
                    return null;
                };
        new StringRedisTemplate(connections).execute(flush);
    }

    @Test
    void twoCopiesShareOneCountEvenForSimultaneousRequests() throws Exception {
        var limit = new Limit(10, Duration.ofMinutes(1));
        var copies = List.of(limiter(connections, limit, PLENTY), limiter(otherConnections, limit, PLENTY));
        UUID account = UUID.randomUUID();
        var results = new ArrayList<Result>();
        try (var customers = Executors.newFixedThreadPool(50)) {
            var together = new CyclicBarrier(50);
            var pending = new ArrayList<Future<Decision>>();
            for (int i = 0; i < 50; i++) {
                var copy = copies.get(i % 2);
                pending.add(
                        customers.submit(
                                () -> {
                                    together.await();
                                    return copy.hold(account);
                                }));
            }
            for (var answer : pending) {
                results.add(answer.get(20, TimeUnit.SECONDS).result());
            }
        }
        assertThat(results).containsOnly(ALLOWED, CUSTOMER_LIMIT);
        assertThat(Collections.frequency(results, ALLOWED)).isEqualTo(10);
        assertThat(copies.getFirst().hold(UUID.randomUUID()).result()).as("another customer").isEqualTo(ALLOWED);
    }

    @Test
    void aTokenComesBackAfterTheAnnouncedWait() throws Exception {
        var limiter = limiter(connections, new Limit(2, Duration.ofSeconds(6)), PLENTY);
        UUID account = UUID.randomUUID();
        assertThat(limiter.hold(account).refused()).isFalse();
        assertThat(limiter.hold(account).refused()).isFalse();
        var refused = limiter.hold(account);
        assertThat(refused.result()).isEqualTo(CUSTOMER_LIMIT);
        assertThat(refused.retryAfter()).isBetween(Duration.ofSeconds(1), Duration.ofSeconds(3));
        Thread.sleep(refused.retryAfter().plusMillis(20));
        assertThat(limiter.hold(account).refused()).isFalse();
        assertThat(limiter.hold(account).refused()).as("only one came back").isTrue();
    }

    @Test
    void aRefusedRequestUsesUpNeitherLimit() {
        var perCustomer = new Limit(2, Duration.ofMinutes(1));
        var overall = new Limit(3, Duration.ofMinutes(1));
        var limiter = limiter(connections, perCustomer, overall);
        UUID greedy = UUID.randomUUID();
        UUID other = UUID.randomUUID();
        assertThat(limiter.hold(greedy).refused()).isFalse();
        assertThat(limiter.hold(greedy).refused()).isFalse();
        for (int i = 0; i < 5; i++) {
            assertThat(limiter.hold(greedy).result()).isEqualTo(CUSTOMER_LIMIT);
        }
        assertThat(limiter.hold(other).result()).as("the last shared token is still there").isEqualTo(ALLOWED);
        assertThat(limiter.hold(other).result()).isEqualTo(OVERALL_LIMIT);
        // Cleared, or the empty overall count refuses again if this runs within the same millisecond.
        new StringRedisTemplate(connections).delete("rate:v1:hold:overall");
        var roomier = limiter(connections, perCustomer, PLENTY);
        assertThat(roomier.hold(other).result()).as("that refusal kept this customer's token").isEqualTo(ALLOWED);
    }

    @Test
    void loginsAreCountedPerUsernameAndAddress() {
        var limiter =
                new RateLimiter(
                        new StringRedisTemplate(connections),
                        PLENTY,
                        PLENTY,
                        new Limit(1, Duration.ofMinutes(1)),
                        metrics);
        assertThat(limiter.login("alice", "10.0.0.1").refused()).isFalse();
        assertThat(limiter.login("alice", "10.0.0.1").refused()).isTrue();
        assertThat(limiter.login("alice", "10.0.0.2").refused()).as("alice elsewhere").isFalse();
        assertThat(limiter.login("bob", "10.0.0.1").refused()).as("someone else here").isFalse();
        assertThat(new StringRedisTemplate(connections).keys("*")).noneMatch(key -> key.contains("alice"));
    }

    @Test
    void countsExpireOnTheirOwn() throws Exception {
        limiter(connections, new Limit(1, Duration.ofSeconds(2)), new Limit(1, Duration.ofSeconds(2)))
                .hold(UUID.randomUUID());
        var redis = new StringRedisTemplate(connections);
        assertThat(redis.keys("*")).hasSize(2);
        Thread.sleep(2200);
        assertThat(redis.keys("*")).isEmpty();
    }

    @Test
    void aRedisThatStopsAnsweringRefusesNobodyAndCountsAgainAfterwards() throws Exception {
        var impatient = server.connect(RedisServer.SHORT);
        var limiter = limiter(impatient, new Limit(1, Duration.ofMinutes(1)), PLENTY);
        UUID account = UUID.randomUUID();
        limiter(connections, new Limit(1, Duration.ofMinutes(1)), PLENTY).hold(account);
        assertThat(limiter.hold(account).refused()).isTrue();
        var docker = server.getDockerClient();
        docker.pauseContainerCmd(server.getContainerId()).exec();
        try {
            long started = System.nanoTime();
            for (int i = 0; i < 20; i++) {
                assertThat(limiter.hold(account).result()).isEqualTo(UNCHECKED);
            }
            assertThat(Duration.ofNanos(System.nanoTime() - started))
                    .as("one timeout, then Redis is left alone")
                    .isLessThan(Duration.ofMillis(500));
        } finally {
            docker.unpauseContainerCmd(server.getContainerId()).exec();
        }
        Thread.sleep(1100);
        assertThat(limiter.hold(account).refused()).isTrue();
        assertThat(metrics.counter("booking.rate.limit.requests", "action", "hold", "result", "unchecked").count())
                .isGreaterThanOrEqualTo(20);
        impatient.destroy();
    }

    @Test
    void aLimitMustAllowSomething() {
        assertThatIllegalArgumentException().isThrownBy(() -> new Limit(0, Duration.ofMinutes(1)));
        assertThatIllegalArgumentException().isThrownBy(() -> new Limit(1, Duration.ZERO));
        assertThatIllegalArgumentException().isThrownBy(() -> new Limit(1, null));
    }

    RateLimiter limiter(LettuceConnectionFactory copy, Limit perCustomer, Limit overall) {
        return new RateLimiter(new StringRedisTemplate(copy), perCustomer, overall, PLENTY, metrics);
    }
}
