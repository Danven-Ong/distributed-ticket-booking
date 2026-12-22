package com.danven.ticketbooking.booking;

import static org.assertj.core.api.Assertions.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

import org.junit.jupiter.api.*;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.*;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.containers.GenericContainer;

import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.json.JsonMapper;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** The cache against a real Redis: sharing, expiry, crowds, failures and a Redis that stops answering. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SeatAvailabilityCacheIT {
    final GenericContainer<?> server = new GenericContainer<>("redis:8.12.2-alpine").withExposedPorts(6379);
    final ObjectMapper json = JsonMapper.builder().build();
    final AtomicInteger reads = new AtomicInteger();
    LettuceConnectionFactory connections;

    @BeforeAll
    void start() {
        server.start();
        connections =
                new LettuceConnectionFactory(
                        new RedisStandaloneConfiguration(server.getHost(), server.getMappedPort(6379)),
                        LettuceClientConfiguration.builder().commandTimeout(Duration.ofMillis(100)).build());
        connections.afterPropertiesSet();
        connections.start();
    }

    @AfterAll
    void stop() {
        connections.destroy();
        server.stop();
    }

    @BeforeEach
    void reset() {
        reads.set(0);
    }

    @Test
    void copiesShareOneAnswerUntilItExpires() throws Exception {
        UUID event = UUID.randomUUID();
        var first = cache(Duration.ofSeconds(1));
        var second = cache(Duration.ofSeconds(1));
        var answer = first.get(event, live(event));
        assertThat(second.get(event, live(event))).isEqualTo(answer);
        assertThat(reads).hasValue(1);
        Thread.sleep(1100);
        assertThat(second.get(event, live(event)).asOf()).isAfter(answer.asOf());
        assertThat(reads).hasValue(2);
    }

    @Test
    void aCrowdCausesOneReadAndEveryoneGetsItsAnswer() throws Exception {
        UUID event = UUID.randomUUID();
        var cache = cache(Duration.ofSeconds(5));
        var answers = crowd(50, () -> cache.get(event, slow(event, 300)));
        assertThat(answers).hasSize(50).containsOnly(answers.getFirst());
        assertThat(reads).hasValue(1);
    }

    @Test
    void aFailureReachesTheWholeCrowdAndIsNotSaved() throws Exception {
        UUID event = UUID.randomUUID();
        var cache = cache(Duration.ofSeconds(5));
        Supplier<SeatAvailabilityResponse> down =
                () -> {
                    slow(event, 300).get();
                    throw new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE);
                };
        var outcomes =
                crowd(
                        20,
                        () -> {
                            try {
                                return cache.get(event, down);
                            } catch (ResponseStatusException failure) {
                                return failure.getStatusCode();
                            }
                        });
        assertThat(outcomes).hasSize(20).containsOnly((Object) HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(reads).hasValue(1);
        assertThat(cache.get(event, live(event)).occurrenceId()).isEqualTo(event);
    }

    @Test
    void anAnswerSlowerThanTheLifetimeIsNotReused() {
        UUID event = UUID.randomUUID();
        var cache = cache(Duration.ofMillis(200));
        cache.get(event, slow(event, 300));
        cache.get(event, live(event));
        assertThat(reads).hasValue(2);
    }

    @Test
    void aRedisThatStopsAnsweringOnlyCostsTheTimeoutAndIsUsedAgainAfterwards() throws Exception {
        UUID event = UUID.randomUUID();
        var cache = cache(Duration.ofSeconds(30));
        cache.get(event, live(event));
        var docker = server.getDockerClient();
        docker.pauseContainerCmd(server.getContainerId()).exec();
        try {
            long started = System.nanoTime();
            for (int i = 0; i < 5; i++) {
                assertThat(cache.get(event, live(event)).occurrenceId()).isEqualTo(event);
            }
            assertThat(Duration.ofNanos(System.nanoTime() - started))
                    .as("one timeout, then Redis is left alone")
                    .isLessThan(Duration.ofMillis(500));
            assertThat(reads).hasValue(6);
        } finally {
            docker.unpauseContainerCmd(server.getContainerId()).exec();
        }
        Thread.sleep(1100);
        cache.get(event, live(event));
        int afterwards = reads.get();
        cache.get(event, live(event));
        assertThat(reads).as("saved answers are used again").hasValue(afterwards);
    }

    SeatAvailabilityCache cache(Duration lifetime) {
        return new SeatAvailabilityCache(
                new StringRedisTemplate(connections), json, lifetime, new SimpleMeterRegistry());
    }

    Supplier<SeatAvailabilityResponse> live(UUID event) {
        return () -> {
            reads.incrementAndGet();
            var seat = new SeatAvailabilityResponse.Seat(UUID.randomUUID(), SeatAvailabilityResponse.Status.HELD);
            return new SeatAvailabilityResponse(event, Instant.EPOCH, Instant.now(), List.of(seat));
        };
    }

    Supplier<SeatAvailabilityResponse> slow(UUID event, long millis) {
        return () -> {
            try {
                Thread.sleep(millis);
            } catch (InterruptedException stopped) {
                throw new IllegalStateException(stopped);
            }
            return live(event).get();
        };
    }

    static <T> List<T> crowd(int size, Callable<T> visit) throws Exception {
        try (var visitors = Executors.newFixedThreadPool(size)) {
            var together = new CyclicBarrier(size);
            var visits = new ArrayList<Future<T>>();
            for (int i = 0; i < size; i++) {
                visits.add(
                        visitors.submit(
                                () -> {
                                    together.await();
                                    return visit.call();
                                }));
            }
            var answers = new ArrayList<T>();
            for (var pending : visits) {
                answers.add(pending.get(20, TimeUnit.SECONDS));
            }
            return answers;
        }
    }
}
