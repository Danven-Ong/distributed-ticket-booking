package com.danven.messaging;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.danven.messaging.telemetry.MessageTracing;
import com.danven.messaging.telemetry.MicrometerMessageTracing;
import com.danven.messaging.telemetry.RedactingSpanFilter;
import io.micrometer.tracing.otel.bridge.*;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.*;
import org.mockito.ArgumentCaptor;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.jdbc.datasource.init.ScriptUtils;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;

/**
 * The durable-messaging trace rule against real PostgreSQL and a real OpenTelemetry SDK: every outbox, quarantine and
 * parked row stores the context of the span that wrote it, and whatever later sends, consumes, replays or drains it
 * starts a new trace linked to that context.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class MessageTracingIT {
    static final String TOPIC = "fixture.commands.v1";
    final PostgreSQLContainer postgres = new PostgreSQLContainer(DockerImageName.parse("postgres:18.6-alpine"));
    final InMemorySpanExporter spans = InMemorySpanExporter.create();
    SdkTracerProvider provider;
    io.micrometer.tracing.Tracer tracer;
    MessageTracing tracing;
    JdbcTemplate db;
    TransactionTemplate tx;
    MessagingRepository repository;
    OutboxService outbox;
    MessageReceiptService receipts;

    @BeforeAll
    void start() throws Exception {
        postgres.start();
        var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        try (var connection = source.getConnection()) {
            ScriptUtils.executeSqlScript(connection, new ClassPathResource("messaging-schema.sql"));
        }
        db = new JdbcTemplate(source);
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        // As in the services: every exported span passes the redaction filter first.
        var exporter = new CompositeSpanExporter(List.of(spans), List.of(), List.of(), List.of(new RedactingSpanFilter()));
        provider = SdkTracerProvider.builder().addSpanProcessor(SimpleSpanProcessor.create(exporter)).build();
        var context = new OtelCurrentTraceContext();
        tracer = new OtelTracer(
                provider.get("test"), context, event -> {}, new OtelBaggageManager(context, List.of(), List.of()));
        tracing = new MicrometerMessageTracing(tracer);
        repository = new MessagingRepository(db, List.of(), tracing);
        outbox = new OutboxService(repository, tx);
        receipts = new MessageReceiptService(repository, tx, new ObjectMapper());
    }

    @AfterAll
    void stop() {
        provider.close();
        postgres.stop();
    }

    @BeforeEach
    void empty() {
        db.execute("TRUNCATE messaging.outbox, messaging.outgoing_sequence, messaging.receipt, messaging.stream_position,"
                + " messaging.quarantine, messaging.parked_message");
        spans.reset();
    }

    @Test
    void outboxRowStoresTheStagingSpanAndNothingWithoutOne() {
        String staging = inSpan("checkout request", () -> {
            enqueue(UUID.randomUUID());
            return tracing.currentTraceparent();
        });
        enqueue(UUID.randomUUID());

        var stored = db.queryForList("SELECT trace_parent FROM messaging.outbox ORDER BY created_at", String.class);
        assertThat(stored).containsExactly(staging, null);
        assertThat(staging).matches(MessageTracing.TRACEPARENT);
        var claimed = outbox.claim();
        assertThat(claimed.traceParent()).isEqualTo(staging);
        assertThat(claimed.waitMillis()).isNotNegative();
    }

    @Test
    @SuppressWarnings("unchecked")
    void relaySendsThePublishSpanAsHeaderAndThePublishSpanLinksToTheStagingSpan() {
        String staging = inSpan("checkout request", () -> {
            enqueue(UUID.randomUUID());
            return tracing.currentTraceparent();
        });
        KafkaTemplate<String, byte[]> publisher = mock(KafkaTemplate.class);
        when(publisher.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
        spans.reset();

        new OutboxRelayWorker(outbox, publisher, 1, Duration.ofMillis(250), tracing).relay();

        var sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(publisher).send(sent.capture());
        var publish = only(SpanKind.PRODUCER);
        assertThat(publish.getName()).isEqualTo(TOPIC + " publish");
        assertLinkedTo(publish, staging);
        var run = named("worker OutboxRelayWorker");
        assertThat(run.getParentSpanContext().isValid()).as("the pass is a root span").isFalse();
        assertThat(run.getAttributes().get(AttributeKey.stringKey("worker"))).isEqualTo("OutboxRelayWorker");
        assertThat(publish.getParentSpanId()).as("publish belongs to the relay pass").isEqualTo(run.getSpanId());
        var header = sent.getValue().headers().lastHeader(MessageTracing.HEADER);
        assertThat(new String(header.value(), StandardCharsets.US_ASCII))
                .as("consumer -> publish -> staging: the header is the publish span")
                .isEqualTo(traceparent(publish));
        assertThat(publish.getAttributes().asMap().toString()).contains("messaging.outbox.wait_ms");
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.outbox WHERE published_at IS NULL", Integer.class))
                .isZero();
    }

    @Test
    @SuppressWarnings("unchecked")
    void rowStagedWithoutContextStillGetsAHeaderFromItsUnlinkedPublishSpan() {
        enqueue(UUID.randomUUID());
        KafkaTemplate<String, byte[]> publisher = mock(KafkaTemplate.class);
        when(publisher.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        new OutboxRelayWorker(outbox, publisher, 1, Duration.ofMillis(250), tracing).relay();

        var publish = only(SpanKind.PRODUCER);
        assertThat(publish.getLinks()).isEmpty();
        var sent = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(publisher).send(sent.capture());
        assertThat(new String(sent.getValue().headers().lastHeader(MessageTracing.HEADER).value(), StandardCharsets.US_ASCII))
                .isEqualTo(traceparent(publish));
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedSendShowsTheRealErrorTypeOnThePublishSpan() {
        enqueue(UUID.randomUUID());
        KafkaTemplate<String, byte[]> publisher = mock(KafkaTemplate.class);
        when(publisher.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new java.util.concurrent.TimeoutException("broker detail")));

        new OutboxRelayWorker(outbox, publisher, 1, Duration.ofMillis(250), tracing).relay();

        var publish = only(SpanKind.PRODUCER);
        assertThat(publish.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(publish.getStatus().getDescription()).as("the status carries no message").isEmpty();
        assertThat(publish.getEvents()).singleElement().satisfies(e -> {
            assertThat(e.getAttributes().get(AttributeKey.stringKey("exception.type")))
                    .isEqualTo("java.util.concurrent.ExecutionException");
            assertThat(e.getAttributes().get(AttributeKey.stringKey("exception.message"))).isNull();
            assertThat(e.getAttributes().get(AttributeKey.stringKey("exception.stacktrace"))).isNull();
        });
        assertThat(spans.getFinishedSpanItems().toString()).doesNotContain("broker detail");
        assertThat(publish.getAttributes().get(AttributeKey.stringKey("error.type")))
                .isEqualTo("java.util.concurrent.ExecutionException");
        assertThat(named("worker OutboxRelayWorker").getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.outbox WHERE published_at IS NULL", Integer.class))
                .as("the message stays unsent for retry")
                .isOne();
    }

    @Test
    void consumerStartsANewTraceLinkedToTheHeaderAndItsOutputCarriesTheConsumerContext() {
        String producer = inSpan("producer", tracing::currentTraceparent);
        spans.reset();
        var delivery = new MessageDeliveryService(receipts, mock(StreamParkingService.class)).withTracing(tracing);

        delivery.deliver(record(producer), () -> enqueue(UUID.randomUUID()));

        var consume = only(SpanKind.CONSUMER);
        assertThat(consume.getName()).isEqualTo(TOPIC + " process");
        assertRootLinkedTo(consume, producer);
        assertThat(consume.getAttributes().asMap().toString())
                .contains("messaging.kafka.delay_ms", "messaging.destination.partition.id", "messaging.kafka.offset");
        assertThat(db.queryForObject("SELECT trace_parent FROM messaging.outbox", String.class))
                .as("a message staged while consuming carries the consumer span")
                .isEqualTo(traceparent(consume));
    }

    @Test
    void listenerRecordsEnvelopeIdentitiesOnTheConsumerSpan() {
        var delivery = new MessageDeliveryService(receipts, mock(StreamParkingService.class)).withTracing(tracing);
        var checkout = UUID.randomUUID();
        var correlation = UUID.randomUUID();

        delivery.deliver(record(null), () -> delivery.identify(
                "HoldRequested", "checkout", checkout, UUID.randomUUID(), UUID.randomUUID(), correlation, null));
        delivery.identify("Outside", null, checkout, null, null, null, null); // no current span: nothing, no error

        var attributes = only(SpanKind.CONSUMER).getAttributes();
        assertThat(attributes.get(AttributeKey.stringKey("aggregate.id"))).isEqualTo(checkout.toString());
        assertThat(attributes.get(AttributeKey.stringKey("aggregate.type"))).isEqualTo("checkout");
        assertThat(attributes.get(AttributeKey.stringKey("correlation.id"))).isEqualTo(correlation.toString());
        assertThat(attributes.get(AttributeKey.stringKey("messaging.message.type"))).isEqualTo("HoldRequested");
        assertThat(attributes.get(AttributeKey.stringKey("causation.id"))).as("nulls are skipped").isNull();
        assertThat(spans.getFinishedSpanItems()).hasSize(1);
    }

    @Test
    void missingOrMalformedHeaderStillProcessesInAnUnlinkedTrace() {
        var delivery = new MessageDeliveryService(receipts, mock(StreamParkingService.class)).withTracing(tracing);
        int[] processed = {0};

        delivery.deliver(record(null), () -> processed[0]++);
        delivery.deliver(record("00-not-a-trace"), () -> processed[0]++);
        delivery.deliver(record("00-" + "0".repeat(32) + "-" + "1".repeat(16) + "-01"), () -> processed[0]++);

        assertThat(processed[0]).isEqualTo(3);
        var consumed = spans.getFinishedSpanItems();
        assertThat(consumed).hasSize(3).allSatisfy(s -> {
            assertThat(s.getLinks()).isEmpty();
            assertThat(s.getParentSpanContext().isValid()).isFalse();
        });
        assertThat(consumed.get(0).getAttributes().asMap().toString()).doesNotContain("trace_link");
        assertThat(consumed.get(1).getAttributes().asMap().toString()).contains("messaging.trace_link=invalid");
        assertThat(consumed.get(2).getAttributes().asMap().toString()).contains("messaging.trace_link=invalid");
    }

    @Test
    void failureReachesTheContainerUnchangedAndMarksTheSpan() {
        var delivery = new MessageDeliveryService(receipts, mock(StreamParkingService.class)).withTracing(tracing);
        var outage = new IllegalStateException("database unavailable");

        assertThatThrownBy(() -> delivery.deliver(record(null), () -> {
                    throw outage;
                }))
                .isSameAs(outage);
        assertThat(only(SpanKind.CONSUMER).getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
    }

    @Test
    void quarantineStoresTheConsumerContextAndReplayLinksToIt() {
        var delivery = new MessageDeliveryService(receipts, mock(StreamParkingService.class)).withTracing(tracing);
        delivery.deliver(record(null), () -> {
            throw new InvalidMessageException("fixture defect");
        });
        var consume = only(SpanKind.CONSUMER);
        assertThat(db.queryForObject("SELECT trace_parent FROM messaging.quarantine", String.class))
                .isEqualTo(traceparent(consume));
        assertThat(db.queryForObject(
                        "SELECT trace_parent FROM messaging.outbox WHERE topic='messaging.quarantine.v1'", String.class))
                .as("the quarantine diagnostic is staged in the same span")
                .isEqualTo(traceparent(consume));

        db.update("UPDATE messaging.quarantine SET replay_requested_at=clock_timestamp()");
        spans.reset();
        var replayed = new ArrayList<String>();
        var replays = new QuarantineReplayService(
                new MessagingMaintenanceRepository(db),
                tx,
                List.of(new QuarantineReplayHandler() {
                    @Override
                    public boolean supports(String topic) {
                        return TOPIC.equals(topic);
                    }

                    @Override
                    public void replay(String topic, String key, byte[] raw) {
                        replayed.add(tracing.currentTraceparent());
                    }
                }),
                tracing);

        new QuarantineReplayWorker(replays, tracing).replay();
        var replay = only(SpanKind.CONSUMER);
        assertThat(replay.getName()).isEqualTo(TOPIC + " replay");
        assertLinkedTo(replay, traceparent(consume));
        assertThat(replay.getParentSpanId())
                .as("the replay belongs to the worker pass that claimed it")
                .isEqualTo(named("worker QuarantineReplayWorker").getSpanId());
        assertThat(replayed).containsExactly(traceparent(replay));
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.quarantine WHERE resolved_at IS NOT NULL",
                        Integer.class))
                .isOne();
    }

    @Test
    @SuppressWarnings("unchecked")
    void idlePassesRecordNothing() {
        KafkaTemplate<String, byte[]> publisher = mock(KafkaTemplate.class);
        new OutboxRelayWorker(outbox, publisher, 1, Duration.ofMillis(250), tracing).relay();
        new QuarantineReplayWorker(
                        new QuarantineReplayService(new MessagingMaintenanceRepository(db), tx, List.of(), tracing),
                        tracing)
                .replay();

        assertThat(spans.getFinishedSpanItems()).isEmpty();
        assertThat(tracing.currentTraceparent()).as("no span left current").isNull();
    }

    @Test
    @SuppressWarnings("unchecked")
    void failedPassIsTracedAsAnErrorWithoutItsMessage() {
        var unavailable = mock(OutboxStore.class);
        when(unavailable.claim()).thenThrow(new IllegalStateException("password=sentinel"));

        new OutboxRelayWorker(unavailable, mock(KafkaTemplate.class), 1, Duration.ofMillis(250), tracing).relay();

        var run = named("worker OutboxRelayWorker");
        assertThat(run.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(run.getAttributes().get(AttributeKey.stringKey("error.type")))
                .isEqualTo("java.lang.IllegalStateException");
        assertThat(spans.getFinishedSpanItems().toString()).doesNotContain("sentinel");
        assertThat(run.getEndEpochNanos()).as("the span is ended").isPositive();
        assertThat(tracing.currentTraceparent()).isNull();
    }

    @Test
    void parkedRowStoresTheParkingSpanContext() {
        var parked = new ParkedMessageRepository(db, tracing);
        var gap = new SequenceGapException.Gap(UUID.randomUUID(), "a".repeat(64), "fixture", UUID.randomUUID(), 3, 1);
        String parking = inSpan("consumer", () -> {
            parked.park(gap, TOPIC, 0, 7, "key", new byte[] {1});
            return tracing.currentTraceparent();
        });
        parked.park(new SequenceGapException.Gap(UUID.randomUUID(), "b".repeat(64), "fixture", gap.aggregate(), 4, 1),
                TOPIC, 0, 8, "key", new byte[] {2});

        var lowest = tx.execute(s -> parked.claimLowest(new ParkedMessageRepository.Stream("fixture", gap.aggregate())));
        assertThat(lowest).get().extracting(ParkedMessageRepository.ParkedRecord::traceParent).isEqualTo(parking);
        assertThat(db.queryForList("SELECT trace_parent FROM messaging.parked_message ORDER BY sequence", String.class))
                .containsExactly(parking, null);
    }

    @Test
    void noopTracingStoresNothingAndRunsWork() {
        var plain = new MessagingRepository(db, List.of());
        tx.executeWithoutResult(s -> plain.enqueue(UUID.randomUUID(), "occurrence", UUID.randomUUID(), 1, TOPIC, "{}"));
        assertThat(db.queryForObject("SELECT trace_parent FROM messaging.outbox", String.class)).isNull();
        assertThat(MessageTracing.noop().inLinkedSpan("x", MessageTracing.Kind.CONSUMER, null, Map.of(), () -> 7))
                .isEqualTo(7);
    }

    void enqueue(UUID aggregate) {
        tx.executeWithoutResult(s -> outbox.enqueue(
                UUID.randomUUID(), "occurrence", aggregate, outbox.nextSequence("occurrence", aggregate), TOPIC, "{}"));
    }

    <T> T inSpan(String name, java.util.function.Supplier<T> work) {
        var span = tracer.nextSpan().name(name).start();
        try (var scope = tracer.withSpan(span)) {
            return work.get();
        } finally {
            span.end();
        }
    }

    static ConsumerRecord<String, byte[]> record(String traceparent) {
        var headers = new RecordHeaders();
        if (traceparent != null) {
            headers.add(MessageTracing.HEADER, traceparent.getBytes(StandardCharsets.US_ASCII));
        }
        return new ConsumerRecord<>(
                TOPIC, 2, 41, System.currentTimeMillis() - 5, TimestampType.CREATE_TIME, 3, 2, "key",
                "{}".getBytes(StandardCharsets.UTF_8), headers, Optional.empty());
    }

    SpanData only(SpanKind kind) {
        var matching = spans.getFinishedSpanItems().stream().filter(s -> s.getKind() == kind).toList();
        assertThat(matching).as("exactly one %s span", kind).hasSize(1);
        return matching.getFirst();
    }

    SpanData named(String name) {
        var matching = spans.getFinishedSpanItems().stream().filter(s -> s.getName().equals(name)).toList();
        assertThat(matching).as("exactly one span named %s", name).hasSize(1);
        return matching.getFirst();
    }

    static void assertRootLinkedTo(SpanData span, String traceparent) {
        assertThat(span.getParentSpanContext().isValid()).as("new trace, not a child").isFalse();
        assertLinkedTo(span, traceparent);
    }

    /** In a different trace from {@code traceparent}, pointing back to it by a link. */
    static void assertLinkedTo(SpanData span, String traceparent) {
        assertThat(span.getTraceId()).isNotEqualTo(traceparent.substring(3, 35));
        assertThat(span.getLinks()).hasSize(1);
        var linked = span.getLinks().getFirst().getSpanContext();
        assertThat(linked.getTraceId()).isEqualTo(traceparent.substring(3, 35));
        assertThat(linked.getSpanId()).isEqualTo(traceparent.substring(36, 52));
    }

    static String traceparent(SpanData span) {
        return "00-" + span.getTraceId() + "-" + span.getSpanId() + "-01";
    }
}
