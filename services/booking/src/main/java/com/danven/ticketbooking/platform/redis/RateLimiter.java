package com.danven.ticketbooking.platform.redis;

import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.nio.charset.StandardCharsets;
import java.security.*;
import java.time.Duration;
import java.util.*;

/**
 * Refuses requests that arrive too often, with one count in Redis for every copy of Booking.
 *
 * <p>Each limit is a bucket of tokens that refills steadily. A request takes one token from each of its buckets, or
 * none at all if any of them is empty. The limits protect speed, never correctness, so nothing is refused while Redis
 * is unavailable.
 */
public class RateLimiter {
    /**
     * Redis runs a script as one step, so two copies can never both take the last token. It uses Redis's own clock and
     * returns {0} when the tokens were taken, otherwise {milliseconds to wait, position of the empty bucket}. A bucket
     * expires once it would be full again, because a missing bucket counts as full.
     */
    @SuppressWarnings("rawtypes")
    private static final RedisScript<List> TAKE =
            RedisScript.of(
                    """
                    local time = redis.call('TIME')
                    local now = time[1] * 1000 + math.floor(time[2] / 1000)
                    local tokens, wait, empty = {}, 0, 0
                    for i, key in ipairs(KEYS) do
                      local size, refill = tonumber(ARGV[2 * i - 1]), tonumber(ARGV[2 * i])
                      local saved = redis.call('HMGET', key, 'tokens', 'at')
                      tokens[i] = size
                      if saved[1] then
                        tokens[i] = math.min(size, saved[1] + math.max(0, now - saved[2]) / refill)
                      end
                      if tokens[i] < 1 then
                        local needed = math.ceil((1 - tokens[i]) * refill)
                        if needed > wait then wait, empty = needed, i end
                      end
                    end
                    if empty > 0 then return {wait, empty} end
                    for i, key in ipairs(KEYS) do
                      redis.call('HSET', key, 'tokens', tokens[i] - 1, 'at', now)
                      redis.call('PEXPIRE', key, math.ceil(ARGV[2 * i - 1] * ARGV[2 * i]))
                    end
                    return {0}
                    """,
                    List.class);

    /**
     * @param requests most requests at once, and the number that come back in each {@code per}
     * @param per time for an empty bucket to fill again
     */
    public record Limit(int requests, Duration per) {
        public Limit {
            if (requests < 1 || per == null || per.toMillis() < 1) {
                throw new IllegalArgumentException("A rate limit needs at least one request and one millisecond");
            }
        }

        private double refillMillis() {
            return (double) per.toMillis() / requests;
        }
    }

    /** What to do with a request, and why. */
    public enum Result {
        ALLOWED,
        /** This customer, or this username and address, is asking too often. */
        CUSTOMER_LIMIT,
        /** All customers together are asking too often. */
        OVERALL_LIMIT,
        /** Redis is unavailable, so the request goes ahead uncounted. */
        UNCHECKED
    }

    /**
     * @param result why the request may go ahead or not
     * @param retryAfter time until a retry can succeed; zero unless refused
     */
    public record Decision(Result result, Duration retryAfter) {
        /**
         * @return whether the request must not go ahead
         */
        public boolean refused() {
            return result == Result.CUSTOMER_LIMIT || result == Result.OVERALL_LIMIT;
        }
    }

    private record Bucket(String key, Limit limit, Result whenEmpty) {}

    private static final Decision UNCHECKED = new Decision(Result.UNCHECKED, Duration.ZERO);

    private final StringRedisTemplate redis;
    private final Limit holdsPerCustomer;
    private final Limit holdsOverall;
    private final Limit logins;
    private final MeterRegistry metrics;
    private final OptionalRedis optional = new OptionalRedis("Rate limiter", "letting every request through");

    /**
     * @param redis client with short timeouts
     * @param holdsPerCustomer new holds by one account
     * @param holdsOverall new holds by everyone together
     * @param logins attempts for one username from one address
     * @param metrics receives {@code booking.rate.limit.requests}, tagged with the action and result
     */
    RateLimiter(
            StringRedisTemplate redis, Limit holdsPerCustomer, Limit holdsOverall, Limit logins, MeterRegistry metrics) {
        this.redis = redis;
        this.holdsPerCustomer = holdsPerCustomer;
        this.holdsOverall = holdsOverall;
        this.logins = logins;
        this.metrics = metrics;
    }

    /**
     * Counts one attempt to hold seats.
     *
     * @param account trusted account ID
     * @return whether it may go ahead
     */
    public Decision hold(UUID account) {
        return take(
                "hold",
                List.of(
                        new Bucket("rate:v1:hold:customer:" + account, holdsPerCustomer, Result.CUSTOMER_LIMIT),
                        new Bucket("rate:v1:hold:overall", holdsOverall, Result.OVERALL_LIMIT)));
    }

    /**
     * Counts one login attempt, successful or not.
     *
     * @param username as the customer typed it
     * @param address the customer's network address
     * @return whether it may go ahead
     */
    public Decision login(String username, String address) {
        // Hashed, so a key has a fixed length whatever was typed, and Redis holds no usernames in plain text.
        String who = HexFormat.of().formatHex(sha256(address + "\n" + username));
        return take("login", List.of(new Bucket("rate:v1:login:" + who, logins, Result.CUSTOMER_LIMIT)));
    }

    /** Connects before the first customer arrives, because a first connection is the slowest. */
    void connect() {
        optional.ask(() -> redis.hasKey("rate:v1:hold:overall"), null);
    }

    private Decision take(String action, List<Bucket> buckets) {
        var keys = buckets.stream().map(Bucket::key).toList();
        var arguments = new ArrayList<String>();
        for (var bucket : buckets) {
            arguments.add(Integer.toString(bucket.limit().requests()));
            arguments.add(Double.toString(bucket.limit().refillMillis()));
        }
        var decision =
                optional.ask(
                        () -> {
                            List<?> answer = redis.execute(TAKE, keys, arguments.toArray());
                            long wait = ((Number) answer.getFirst()).longValue();
                            var result =
                                    wait == 0
                                            ? Result.ALLOWED
                                            : buckets.get(((Number) answer.get(1)).intValue() - 1).whenEmpty();
                            return new Decision(result, Duration.ofMillis(wait));
                        },
                        UNCHECKED);
        metrics.counter(
                        "booking.rate.limit.requests",
                        "action",
                        action,
                        "result",
                        decision.result().name().toLowerCase(Locale.ROOT))
                .increment();
        return decision;
    }

    private static byte[] sha256(String text) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }
}
