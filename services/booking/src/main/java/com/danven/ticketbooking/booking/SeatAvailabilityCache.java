package com.danven.ticketbooking.booking;

import io.micrometer.core.instrument.MeterRegistry;

import org.slf4j.*;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.ObjectMapper;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.*;
import java.util.function.Supplier;

/**
 * Keeps each event's seat availability in Redis for a moment, shared by every copy of Booking, so a crowd viewing one
 * event costs Inventory about one read per copy and lifetime. Availability is advisory: only Inventory's hold
 * transaction allocates a seat, so a slightly old answer can never sell one twice.
 *
 * <p>Redis is optional at runtime. When it fails or is slow, reads go to Inventory and Redis is left alone for a second.
 */
class SeatAvailabilityCache {
    private static final Logger log = LoggerFactory.getLogger(SeatAvailabilityCache.class);
    private static final Duration PAUSE = Duration.ofSeconds(1);

    private final StringRedisTemplate redis;
    private final ObjectMapper json;
    private final Duration lifetime;
    private final MeterRegistry metrics;
    private final ConcurrentMap<UUID, CompletableFuture<SeatAvailabilityResponse>> loading = new ConcurrentHashMap<>();
    private volatile long pausedAt = System.nanoTime() - PAUSE.toNanos();

    /**
     * @param redis client with short timeouts; a slow Redis must cost less than the read it saves
     * @param json serializer for the saved answers
     * @param lifetime longest time an answer is reused, counted from the moment its live read began
     * @param metrics receives {@code booking.availability.reads}, tagged hit, miss or shared
     */
    SeatAvailabilityCache(StringRedisTemplate redis, ObjectMapper json, Duration lifetime, MeterRegistry metrics) {
        this.redis = redis;
        this.json = json;
        this.lifetime = lifetime;
        this.metrics = metrics;
    }

    /**
     * @param event event occurrence
     * @param live read from Inventory; its failures reach every waiting caller and are never saved
     * @return a saved answer, or the result of one live read that simultaneous callers share
     */
    SeatAvailabilityResponse get(UUID event, Supplier<SeatAvailabilityResponse> live) {
        var saved = read(event);
        if (saved != null) {
            return counted("hit", saved);
        }
        var mine = new CompletableFuture<SeatAvailabilityResponse>();
        var running = loading.putIfAbsent(event, mine);
        if (running != null) {
            return counted("shared", join(running));
        }
        try {
            // The previous read may have been saved between this caller's lookup and its turn.
            var answer = read(event);
            if (answer == null) {
                long started = System.nanoTime();
                answer = live.get();
                save(event, answer, started);
                counted("miss", answer);
            } else {
                counted("hit", answer);
            }
            mine.complete(answer);
            return answer;
        } catch (RuntimeException | Error failure) {
            mine.completeExceptionally(failure);
            throw failure;
        } finally {
            loading.remove(event, mine);
        }
    }

    private static SeatAvailabilityResponse join(CompletableFuture<SeatAvailabilityResponse> running) {
        try {
            return running.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException original) {
                throw original;
            }
            throw failure;
        }
    }

    private SeatAvailabilityResponse read(UUID event) {
        if (paused()) {
            return null;
        }
        try {
            String saved = redis.opsForValue().get(key(event));
            return saved == null ? null : json.readValue(saved, SeatAvailabilityResponse.class);
        } catch (DataAccessException | JacksonException failure) {
            pause(failure);
            return null;
        }
    }

    /** A read that took part of the lifetime is kept for the rest of it, so a slow answer is never reused late. */
    private void save(UUID event, SeatAvailabilityResponse answer, long started) {
        long left = lifetime.toMillis() - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started);
        if (left <= 0 || paused()) {
            return;
        }
        try {
            redis.opsForValue().set(key(event), json.writeValueAsString(answer), Duration.ofMillis(left));
        } catch (DataAccessException | JacksonException failure) {
            pause(failure);
        }
    }

    private boolean paused() {
        return System.nanoTime() - pausedAt < PAUSE.toNanos();
    }

    private void pause(Exception failure) {
        if (!paused()) {
            log.warn("Availability cache unavailable, reading Inventory instead: {}", failure.getClass().getSimpleName());
        }
        pausedAt = System.nanoTime();
    }

    private SeatAvailabilityResponse counted(String result, SeatAvailabilityResponse answer) {
        metrics.counter("booking.availability.reads", "result", result).increment();
        return answer;
    }

    private static String key(UUID event) {
        return "availability:v1:" + event;
    }
}
