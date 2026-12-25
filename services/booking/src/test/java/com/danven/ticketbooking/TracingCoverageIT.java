package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.java11.instrument.binder.jdk.MicrometerHttpClient;
import io.micrometer.observation.ObservationRegistry;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.ActiveProfiles;

import java.net.URI;
import java.net.http.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Span coverage on Booking's real paths (from the M5.1 spike): one SERVER span per request, JDBC spans inside it, one
 * CLIENT span per instrumented JDK client call with context propagated, and the real {@code MessageTracing} wired in.
 * Idle scheduler ticks, Spring Security internals and SQL outside any work leave no spans; a worker pass that finds
 * work is one root span holding its SQL and publish spans.
 */
@ActiveProfiles("demo")
@Import({TestcontainersConfiguration.class, TracingCoverageIT.Exporter.class})
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"management.tracing.sampling.probability=1.0"})
class TracingCoverageIT {
    static final String SEATS = "/api/v1/events/00000000-0000-0000-0000-000000000001/seats";

    @TestConfiguration(proxyBeanMethods = false)
    static class Exporter {
        @Bean
        InMemorySpanExporter inMemorySpanExporter() {
            return InMemorySpanExporter.create();
        }
    }

    @LocalServerPort int port;
    @Autowired InMemorySpanExporter spans;
    @Autowired SdkTracerProvider tracer;
    @Autowired ObservationRegistry observations;
    @Autowired MeterRegistry meters;

    @BeforeEach
    void reset() {
        flush();
        spans.reset();
    }

    @Test
    void plainRequestGivesOneServerSpanAndJdbcChildren() throws Exception {
        var plain = HttpClient.newHttpClient();
        var response = plain.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + SEATS)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        var all = finished();
        print("plain request", all);

        var servers = all.stream().filter(s -> s.getKind() == SpanKind.SERVER).toList();
        assertThat(servers).as("exactly one server span per request").hasSize(1);
        var trace = servers.getFirst().getTraceId();
        var jdbc = all.stream().filter(s -> s.getTraceId().equals(trace) && s.getKind() == SpanKind.CLIENT).toList();
        assertThat(jdbc).as("JDBC spans inside the request trace").isNotEmpty();
        assertThat(jdbc)
                .allSatisfy(s -> assertThat(s.getAttributes().asMap().toString()).doesNotContain("00000000-0000-0000-0000-000000000001"));
        assertThat(all).as("no Spring Security internal spans").noneMatch(s -> s.getName().contains("security"));
        assertThat(servers.getFirst().getAttributes().asMap().toString())
                .as("raw URL removed; the route template stays")
                .doesNotContain("http.url")
                .contains("{id}/seats");
    }

    @Autowired org.springframework.transaction.support.TransactionTemplate tx;

    @Test
    void idleWorkersLeaveNoTracesAndAPassWithWorkIsOneRootSpan() throws Exception {
        Thread.sleep(3000); // a dozen relay polls and several reconciliation ticks, all idle
        var idle = finished();
        print("idle", idle);
        assertThat(idle).as("no scheduler tick spans").noneMatch(s -> s.getName().startsWith("task"));
        assertThat(idle)
                .as("no root SQL spans from idle polls")
                .noneMatch(s -> !s.getParentSpanContext().isValid() && s.getKind() == SpanKind.CLIENT);

        spans.reset();
        // As the reconciliation services do it: an idle-looking poll, then the pass begins inside the same
        // transaction once it has found work, and ends after the commit.
        try (var run = messageTracing.workerRun("FixtureWorker")) {
            tx.executeWithoutResult(t -> {
                jdbc.queryForObject("SELECT 1", Integer.class);
                run.begin();
                jdbc.queryForObject("SELECT 2", Integer.class);
            });
        }
        assertThat(messageTracing.currentTraceparent()).as("no span left current after the pass").isNull();
        var all = finished();
        print("worker pass", all);
        var runs = all.stream().filter(s -> s.getName().equals("worker FixtureWorker")).toList();
        assertThat(runs).hasSize(1);
        var run = runs.getFirst();
        assertThat(run.getParentSpanContext().isValid()).isFalse();
        assertThat(all).as("nothing outside the pass").allMatch(s -> s.getTraceId().equals(run.getTraceId()));
        assertThat(all)
                .as("the SQL after begin() is inside the pass")
                .anyMatch(s -> s.getKind() == SpanKind.CLIENT
                        && s.getAttributes().asMap().toString().contains("SELECT 2"));
        assertThat(all).noneMatch(s -> s.getAttributes().asMap().toString().contains("SELECT 1"));
    }

    @Autowired org.springframework.jdbc.core.JdbcTemplate jdbc;

    @Test
    void instrumentedJdkClientPropagatesAndGivesOneClientSpan() throws Exception {
        var client = MicrometerHttpClient.instrumentationBuilder(HttpClient.newHttpClient(), meters)
                .observationRegistry(observations)
                .build();
        var response = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + SEATS)).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        var all = finished();
        print("instrumented JDK client", all);

        var server = all.stream().filter(s -> s.getKind() == SpanKind.SERVER).toList();
        var outgoing = all.stream()
                .filter(s -> s.getKind() == SpanKind.CLIENT && s.getName().toLowerCase().contains("http"))
                .toList();
        assertThat(outgoing).as("one HTTP client span").hasSize(1);
        assertThat(server).hasSize(1);
        assertThat(server.getFirst().getTraceId()).as("traceparent propagated").isEqualTo(outgoing.getFirst().getTraceId());
        assertThat(server.getFirst().getParentSpanId()).isEqualTo(outgoing.getFirst().getSpanId());
        assertThat(outgoing.getFirst().getAttributes().asMap().toString())
                .as("no raw URL on the client span either")
                .doesNotContain("http.url")
                .doesNotContain("00000000-0000-0000-0000-000000000001");
    }

    @Autowired com.danven.messaging.telemetry.MessageTracing messageTracing;
    @Autowired io.micrometer.tracing.Tracer micrometerTracer;
    @Autowired org.springframework.context.ApplicationContext context;

    @Test
    void serviceWiringGivesRealMessageTracing() {
        System.out.println("SPAN messageTracing=" + messageTracing.getClass().getName());
        assertThat(messageTracing).isInstanceOf(com.danven.messaging.telemetry.MicrometerMessageTracing.class);
        assertThat(context.getBeanNamesForType(io.opentelemetry.sdk.trace.export.SpanExporter.class))
                .as("default settings: no OTLP exporter, only the test's in-memory one")
                .containsExactly("inMemorySpanExporter");
        var span = micrometerTracer.nextSpan().name("wiring").start();
        try (var scope = micrometerTracer.withSpan(span)) {
            assertThat(messageTracing.currentTraceparent()).matches(com.danven.messaging.telemetry.MessageTracing.TRACEPARENT);
        } finally {
            span.end();
        }
    }

    List<SpanData> finished() {
        flush();
        return spans.getFinishedSpanItems();
    }

    void flush() {
        tracer.forceFlush().join(5, TimeUnit.SECONDS);
    }

    static void print(String label, List<SpanData> all) {
        System.out.println("=== SPANS " + label + ": " + all.size() + " spans");
        for (var s : all) {
            System.out.println("SPAN " + s.getKind() + " | " + s.getName() + " | trace=" + s.getTraceId().substring(0, 8)
                    + " parent=" + s.getParentSpanId().substring(0, 8) + " | "
                    + s.getAttributes().asMap().entrySet().stream()
                            .map(e -> e.getKey().getKey() + "=" + e.getValue())
                            .collect(Collectors.joining(", ")));
        }
    }
}
