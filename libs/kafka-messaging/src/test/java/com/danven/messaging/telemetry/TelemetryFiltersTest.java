package com.danven.messaging.telemetry;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.otel.bridge.OtelFinishedSpan;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;

/** The two shared telemetry rules: which observations are recorded, and what an exported span may carry. */
class TelemetryFiltersTest {
    @Test
    @SuppressWarnings("unchecked")
    void noiseFilterDropsSchedulerTicksSecuritySpansAndSqlOutsideAnyWork() {
        var tracer = mock(Tracer.class);
        ObjectProvider<Tracer> provider = mock(ObjectProvider.class);
        when(provider.getIfAvailable()).thenReturn(tracer);
        var filter = new TelemetryNoiseFilter(provider);
        var context = new Observation.Context();

        assertThat(filter.test("tasks.scheduled.execution", context)).isFalse();
        assertThat(filter.test("spring.security.filterchains", context)).isFalse();
        assertThat(filter.test("jdbc.query", context)).as("an idle poll's SQL").isFalse();
        assertThat(filter.test("http.server.requests", context)).isTrue();

        when(tracer.currentSpan()).thenReturn(mock(Span.class));
        assertThat(filter.test("jdbc.query", context)).as("SQL inside a worker pass or linked span").isTrue();

        when(tracer.currentSpan()).thenReturn(null);
        var registry = ObservationRegistry.create();
        registry.observationConfig().observationHandler(c -> true).observationPredicate(filter);
        var request = Observation.start("http.server.requests", registry);
        try (var scope = request.openScope()) {
            var child = new Observation.Context();
            child.setParentObservation(registry.getCurrentObservation());
            assertThat(filter.test("jdbc.query", child)).as("SQL inside a request").isTrue();
        } finally {
            request.stop();
        }

        var tick = Observation.start("tasks.scheduled.execution", registry);
        assertThat(tick.isNoop()).as("the tick itself is dropped").isTrue();
        var underTick = new Observation.Context();
        underTick.setParentObservation(tick);
        assertThat(filter.test("jdbc.query", underTick)).as("a dropped tick is no parent").isFalse();
    }

    @Test
    void redactionKeepsTheErrorTypeAndRemovesMessagesUrlsAndBoundValues() {
        var exporter = InMemorySpanExporter.create();
        SpanData raw;
        try (var provider =
                SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build()) {
            var span = provider.get("test").spanBuilder("GET /checkouts/{id}").startSpan();
            span.setAttribute("http.url", "/checkouts/3f1c?token=sentinel");
            span.setAttribute("url.query", "token=sentinel");
            span.setAttribute("jdbc.params[0]", "(sentinel)");
            span.setAttribute("uri", "/checkouts/{id}");
            span.recordException(new IllegalStateException("password=sentinel"));
            span.setStatus(StatusCode.ERROR, "password=sentinel");
            span.end();
            raw = exporter.getFinishedSpanItems().getFirst(); // shutdown clears the exporter
        }
        assertThat(raw.toString()).as("the raw span does carry the sentinels").contains("sentinel");

        SpanData redacted = OtelFinishedSpan.toOtel(new RedactingSpanFilter().map(OtelFinishedSpan.fromOtel(raw)));

        assertThat(redacted.toString()).doesNotContain("sentinel");
        assertThat(redacted.getAttributes().get(AttributeKey.stringKey("uri"))).isEqualTo("/checkouts/{id}");
        assertThat(redacted.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(redacted.getEvents()).singleElement().satisfies(e -> assertThat(
                        e.getAttributes().get(AttributeKey.stringKey("exception.type")))
                .isEqualTo("java.lang.IllegalStateException"));
        assertThat(RedactingSpanFilter.redact(Attributes.of(AttributeKey.stringKey("user.name"), "x")).isEmpty()).isTrue();
    }
}
