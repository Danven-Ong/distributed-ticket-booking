package com.danven.ticketbooking.platform.redis;

import org.slf4j.*;
import org.springframework.dao.DataAccessException;

import tools.jackson.core.JacksonException;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Runs Redis commands for a feature that must keep working without Redis. After a failure or timeout, Redis is left
 * alone for a second, so an outage costs one short wait per second instead of one per request.
 */
public final class OptionalRedis {
    private static final Logger log = LoggerFactory.getLogger(OptionalRedis.class);
    private static final Duration PAUSE = Duration.ofSeconds(1);

    private final String feature;
    private final String fallback;
    private final AtomicBoolean down = new AtomicBoolean();
    private volatile long pausedAt = System.nanoTime() - PAUSE.toNanos();

    /**
     * @param feature name used in the log, such as "Availability cache"
     * @param fallback what happens meanwhile, also for the log
     */
    public OptionalRedis(String feature, String fallback) {
        this.feature = feature;
        this.fallback = fallback;
    }

    /**
     * @param command one Redis operation, including reading or writing its JSON
     * @param otherwise the answer while Redis is failing or being left alone
     * @return the command's own answer, or {@code otherwise}
     */
    public <T> T ask(Supplier<T> command, T otherwise) {
        if (System.nanoTime() - pausedAt < PAUSE.toNanos()) {
            return otherwise;
        }
        try {
            T answer = command.get();
            if (down.get() && down.compareAndSet(true, false)) {
                log.info("{}: Redis is back", feature);
            }
            return answer;
        } catch (DataAccessException | JacksonException failure) {
            pausedAt = System.nanoTime();
            if (down.compareAndSet(false, true)) {
                log.warn("{}: Redis failed, {}: {}", feature, fallback, failure.getClass().getSimpleName());
            }
            return otherwise;
        }
    }
}
