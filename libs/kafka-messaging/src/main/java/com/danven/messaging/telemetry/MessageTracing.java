package com.danven.messaging.telemetry;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.regex.Pattern;

/**
 * Trace context across durable messaging. Every durable messaging row (outbox, quarantine, parked) stores the W3C
 * {@code traceparent} of the span that wrote it; whatever later processes the row starts a new trace <em>linked</em> to
 * that context, never a child of it. A trace therefore stays one bounded unit of work even when the relay sends late or
 * a record is redelivered or replayed; the waiting time is recorded as span attributes instead.
 *
 * <p>Business identities (message, operation, correlation and causation IDs) are separate and never derived from trace
 * IDs. Implementations must not let tracing failures reach business work.
 *
 * <p>Scheduled workers trace a pass only when it finds work ({@link #workerRun}), so idle polls add no traces.
 */
public interface MessageTracing {
    /**
     * Kafka header carrying the relay's publish span, which links to the staging span; the only tracing header the
     * library sends.
     */
    String HEADER = "traceparent";

    Pattern TRACEPARENT = Pattern.compile("00-(?!0{32})[0-9a-f]{32}-(?!0{16})[0-9a-f]{16}-[0-9a-f]{2}");

    /** Span roles, mirroring the OpenTelemetry kinds the library uses. */
    enum Kind {
        PRODUCER,
        CONSUMER,
        INTERNAL
    }

    /**
     * @return the current span's {@code traceparent}, or null when no sampled span is current
     */
    String currentTraceparent();

    /**
     * Runs work in a new span linked to {@code link}: a child of the current worker run when there is one, otherwise a
     * root span. Either way the producing context is a link, never the parent.
     *
     * @param name bounded span name, such as {@code "booking.commands.v1 process"}
     * @param kind span role
     * @param link producing context, or null/invalid for an unlinked root span
     * @param attributes bounded diagnostic attributes; never payloads, credentials or personal data
     * @param work the business work; its exceptions propagate unchanged after being recorded on the span (a
     *     {@link CheckedFailure} is recorded as the exception it carries)
     * @return the work's result
     */
    <T> T inLinkedSpan(String name, Kind kind, String link, Map<String, String> attributes, Supplier<T> work);

    /**
     * @see #inLinkedSpan(String, Kind, String, Map, Supplier)
     */
    default void runLinked(String name, Kind kind, String link, Map<String, String> attributes, Runnable work) {
        inLinkedSpan(
                name,
                kind,
                link,
                attributes,
                () -> {
                    work.run();
                    return null;
                });
    }

    /**
     * Adds attributes to the current span, if there is one. For business and envelope identities (random UUIDs), never
     * payloads, credentials or personal data; never use them as metric labels.
     *
     * @param attributes bounded-key attributes; null values are skipped
     */
    default void tagCurrent(Map<String, String> attributes) {}

    /**
     * @return envelope identities as span attributes, skipping nulls: {@code messaging.message.id},
     *     {@code messaging.message.type}, {@code aggregate.type}, {@code aggregate.id}, {@code operation.id},
     *     {@code correlation.id}, {@code causation.id}
     */
    static Map<String, String> envelope(
            String type,
            String aggregateType,
            UUID aggregateId,
            UUID messageId,
            UUID operationId,
            UUID correlationId,
            UUID causationId) {
        var attributes = new LinkedHashMap<String, String>();
        put(attributes, "messaging.message.id", messageId);
        put(attributes, "messaging.message.type", type);
        put(attributes, "aggregate.type", aggregateType);
        put(attributes, "aggregate.id", aggregateId);
        put(attributes, "operation.id", operationId);
        put(attributes, "correlation.id", correlationId);
        put(attributes, "causation.id", causationId);
        return attributes;
    }

    private static void put(Map<String, String> attributes, String key, Object value) {
        if (value != null) {
            attributes.put(key, value.toString());
        }
    }

    /**
     * Starts one pass of a scheduled worker. Nothing is recorded unless the pass calls {@link WorkerRun#begin()} or
     * {@link WorkerRun#failed(Throwable)}; the span then starts at the time of this call, so it covers the poll too.
     * Use in try-with-resources on the worker's own thread.
     *
     * @param worker bounded worker name, the class's simple name
     * @return the pass
     */
    default WorkerRun workerRun(String worker) {
        return WorkerRun.NONE;
    }

    /**
     * One scheduled worker pass. {@link #begin()} opens the pass's root span ({@code worker <name>}, attribute
     * {@code worker}) and makes it current until {@link #close()}, so the work done afterwards (SQL, HTTP calls, staged
     * messages, linked spans) belongs to it. Call {@code begin()} only where no other span of the pass is open.
     */
    interface WorkerRun extends AutoCloseable {
        /** Records nothing. */
        WorkerRun NONE = new WorkerRun() {
            @Override
            public void begin() {}

            @Override
            public void failed(Throwable failure) {}

            @Override
            public void close() {}
        };

        /** The pass found work: start its span, once. */
        void begin();

        /**
         * The pass failed: start the span if needed and mark it as an error.
         *
         * @param failure what failed; only its type is exported
         */
        void failed(Throwable failure);

        /** Ends the span, if one was started. */
        @Override
        void close();
    }

    /**
     * Carries a checked exception out of traced work; the span records the carried exception, and the caller unwraps
     * it.
     */
    final class CheckedFailure extends RuntimeException {
        /**
         * @param original the checked failure
         */
        public CheckedFailure(Exception original) {
            super(null, original, false, false);
        }

        /**
         * @return the checked failure
         */
        public Exception original() {
            return (Exception) getCause();
        }
    }

    /**
     * @param value a received or stored header value
     * @return the value when it is a well-formed version-00 {@code traceparent}, otherwise null
     */
    static String valid(String value) {
        return value != null && TRACEPARENT.matcher(value).matches() ? value : null;
    }

    /**
     * @return tracing that records nothing, used when the service has no tracer
     */
    static MessageTracing noop() {
        return Noop.INSTANCE;
    }

    /** Records nothing and runs work directly. */
    final class Noop implements MessageTracing {
        static final Noop INSTANCE = new Noop();

        private Noop() {}

        @Override
        public String currentTraceparent() {
            return null;
        }

        @Override
        public <T> T inLinkedSpan(String name, Kind kind, String link, Map<String, String> attributes, Supplier<T> work) {
            return work.get();
        }
    }
}
