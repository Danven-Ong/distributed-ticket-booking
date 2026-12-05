package com.danven.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;
import java.util.function.IntConsumer;

/**
 * Test-only process crashes at the messaging boundaries where a crash is hardest to get right. Inert unless
 * {@code messaging.crash-point} is set: every {@link #reach} is then a single volatile read. When set, the process halts
 * with exit code 137 (no shutdown hooks, no transaction completion, like a killed container) the first time the named
 * point is reached, optionally only for one topic. The marker file is created just before halting, so the restarted
 * process runs normally.
 *
 * <ul>
 *   <li>{@code outbox.before-commit}: a staged message's business transaction is about to commit; it rolls back.
 *   <li>{@code outbox.after-commit}: the transaction committed; the caller never hears back.
 *   <li>{@code relay.after-send}: Kafka acknowledged the record; the outbox row is still unpublished, so it is sent
 *       again after restart.
 *   <li>{@code receipt.after-commit}: a consumed record's effect and receipt committed; its offset is not, so it is
 *       delivered again after restart.
 * </ul>
 */
public final class CrashPoints {
    /** Every supported point. */
    public static final Set<String> NAMES =
            Set.of("outbox.before-commit", "outbox.after-commit", "relay.after-send", "receipt.after-commit");

    private static final Logger log = LoggerFactory.getLogger(CrashPoints.class);
    private static volatile CrashPoints active;

    private final String point;
    private final String topic;
    private final Path marker;
    private final IntConsumer halt;

    private CrashPoints(String point, String topic, Path marker, IntConsumer halt) {
        this.point = point;
        this.topic = topic;
        this.marker = marker;
        this.halt = halt;
    }

    /** The point armed for this process, as configured at startup; {@code none} when inert. */
    public record Armed(String point) {}

    /** @return true when a point is armed, so callers can skip setting up hooks that would never fire */
    public static boolean armed() {
        return active != null;
    }

    /**
     * @param name point being passed
     * @param topic message topic at that point
     * @param subject what is being handled (message ID, or a consumed record's position), logged when halting
     */
    public static void reach(String name, String topic, Object subject) {
        CrashPoints configured = active;
        if (configured != null) {
            configured.hit(name, topic, subject);
        }
    }

    /**
     * Arms one point for this process, or disarms all when {@code point} is blank.
     *
     * @param point one of {@link #NAMES}, or blank
     * @param topic only crash for this topic; blank for any
     * @param marker once-only marker file; required when a point is set
     * @param halt process exit, {@code Runtime.getRuntime()::halt} outside tests
     */
    public static Armed configure(String point, String topic, String marker, IntConsumer halt) {
        if (point == null || point.isBlank()) {
            active = null;
            return new Armed("none");
        }
        if (!NAMES.contains(point)) {
            throw new IllegalArgumentException("Unknown messaging.crash-point " + point + "; expected one of " + NAMES);
        }
        if (marker == null || marker.isBlank()) {
            throw new IllegalArgumentException("messaging.crash-point needs messaging.crash-point-marker");
        }
        active = new CrashPoints(point, topic == null || topic.isBlank() ? null : topic, Path.of(marker), halt);
        log.warn(
                "Messaging crash point armed point={} topic={} marker={}; test use only",
                point,
                active.topic == null ? "any" : active.topic,
                marker);
        return new Armed(point);
    }

    private void hit(String name, String at, Object subject) {
        if (!point.equals(name) || (topic != null && !topic.equals(at))) {
            return;
        }
        try {
            Files.createFile(marker);
        } catch (FileAlreadyExistsException alreadyCrashed) {
            return;
        } catch (IOException failure) {
            throw new IllegalStateException("Cannot write crash point marker " + marker, failure);
        }
        log.error("Messaging crash point reached point={} topic={} subject={}; halting", name, at, subject);
        halt.accept(137);
    }
}
