package com.danven.messaging.telemetry;

import io.micrometer.tracing.exporter.FinishedSpan;
import io.micrometer.tracing.exporter.SpanFilter;
import io.micrometer.tracing.otel.bridge.OtelFinishedSpan;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.trace.data.DelegatingSpanData;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.data.StatusData;

import java.util.List;
import java.util.Set;

/**
 * Removes private values before a span leaves the process: exception messages and stack traces, error descriptions, raw
 * URLs and SQL bound values. The exception type and route template stay. The Collector applies the same rules again.
 */
public final class RedactingSpanFilter implements SpanFilter {
    /** Attribute keys never exported. */
    static final Set<String> DENIED = Set.of(
            "http.url", "url.full", "url.query", "url.path", "http.target", "exception.message", "exception.stacktrace");

    /** Attribute key prefixes never exported. */
    static final List<String> DENIED_PREFIXES = List.of("jdbc.params", "enduser.", "user.");

    @Override
    public FinishedSpan map(FinishedSpan span) {
        return OtelFinishedSpan.fromOtel(new Redacted(OtelFinishedSpan.toOtel(span)));
    }

    static boolean denied(String key) {
        return DENIED.contains(key) || DENIED_PREFIXES.stream().anyMatch(key::startsWith);
    }

    static Attributes redact(Attributes attributes) {
        var kept = Attributes.builder();
        attributes.forEach((key, value) -> {
            if (!denied(key.getKey())) {
                @SuppressWarnings("unchecked")
                AttributeKey<Object> typed = (AttributeKey<Object>) key;
                kept.put(typed, value);
            }
        });
        return kept.build();
    }

    private static final class Redacted extends DelegatingSpanData {
        private final Attributes attributes;
        private final List<EventData> events;

        Redacted(SpanData delegate) {
            super(delegate);
            attributes = redact(delegate.getAttributes());
            events = delegate.getEvents().stream()
                    .map(e -> EventData.create(e.getEpochNanos(), e.getName(), redact(e.getAttributes())))
                    .toList();
        }

        @Override
        public Attributes getAttributes() {
            return attributes;
        }

        @Override
        public List<EventData> getEvents() {
            return events;
        }

        @Override
        public int getTotalRecordedEvents() {
            return events.size();
        }

        @Override
        public int getTotalAttributeCount() {
            return attributes.size();
        }

        @Override
        public StatusData getStatus() {
            var status = super.getStatus();
            return status.getStatusCode() == StatusCode.ERROR ? StatusData.error() : status;
        }
    }
}
