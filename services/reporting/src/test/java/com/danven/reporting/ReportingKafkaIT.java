package com.danven.reporting;

import static com.danven.reporting.messaging.ReportingFactContracts.*;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

import com.danven.messaging.QuarantineReplayService;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.mockito.ArgumentMatchers;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

/**
 * Reporting's projector on a real broker and database: Booking and Payment are simulated by raw producers. Offsets
 * must advance only after the projection or quarantine transaction commits.
 */
@SpringBootTest(
        properties = {
            "messaging.security-protocol=PLAINTEXT",
            "messaging.session-timeout-ms=6000",
            "messaging.heartbeat-interval-ms=1000",
            "messaging.relay-delay-ms=50",
            "reporting.read-token=test-read-token",
            "reporting.lag-interval-ms=300",
            "reporting.stale-after=PT3S",
            // Replay is driven directly by the test, not the 5-second worker.
            "messaging.replay.initial-delay=PT1H"
        })
@TestMethodOrder(MethodOrderer.MethodName.class)
class ReportingKafkaIT {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.2");
    static final String GROUP = "reporting-projections-v1";
    static final String QUARANTINE_TOPIC = "messaging.quarantine.v1";
    static final AtomicBoolean failSends = new AtomicBoolean();

    static {
        postgres.start();
        kafka.start();
        var retained = Map.of("cleanup.policy", "delete", "retention.ms", "-1", "retention.bytes", "-1");
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(List.of(
                            new NewTopic(CHECKOUT_TOPIC, 3, (short) 1).configs(retained),
                            new NewTopic(PAYMENT_TOPIC, 3, (short) 1).configs(retained),
                            new NewTopic(QUARANTINE_TOPIC, 3, (short) 1)))
                    .all()
                    .get(30, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("messaging.bootstrap", kafka::getBootstrapServers);
    }

    @Autowired JdbcTemplate db;
    @Autowired OccurrenceReportService reports;
    @Autowired KafkaListenerEndpointRegistry listeners;
    @Autowired QuarantineReplayService replays;

    @MockitoSpyBean(name = "workflowKafkaTemplate")
    KafkaTemplate<String, byte[]> publisher;

    KafkaProducer<String, byte[]> producer;

    @BeforeEach
    void clients() {
        failSends.set(false);
        doAnswer(call -> failSends.get()
                        ? CompletableFuture.failedFuture(new KafkaException("Injected quarantine publication failure"))
                        : call.callRealMethod())
                .when(publisher)
                .send(ArgumentMatchers.<ProducerRecord<String, byte[]>>any());
        producer = new KafkaProducer<>(
                Map.of("bootstrap.servers", kafka.getBootstrapServers(), "acks", "all"),
                new StringSerializer(),
                new ByteArraySerializer());
    }

    @AfterEach
    void close() {
        failSends.set(false);
        producer.close();
    }

    @Test
    void a_lateOlderVersionAfterANewerOneEndsAtTheNewerVersionLive() throws Exception {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        long stale = counter("booking", "stale_count");
        send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));
        send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 2, "CONFIRMED"));
        var last = send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));

        await(() -> committed(last) > last.offset());
        assertThat(version("checkout_projection", "checkout_id", checkout)).isEqualTo(2);
        assertThat(db.queryForObject(
                        "SELECT resolution FROM reporting.checkout_projection WHERE checkout_id=?", String.class, checkout))
                .isEqualTo("CONFIRMED");
        assertThat(counter("booking", "stale_count")).isEqualTo(stale + 1);
        assertThat(quarantined(last)).isZero();
    }

    @Test
    void b_newerFirstAndMissingVersionsNeverBlock() throws Exception {
        UUID first = UUID.randomUUID(), gap = UUID.randomUUID(), occurrence = UUID.randomUUID();
        send(CHECKOUT_TOPIC, first, TestFacts.checkout(first, occurrence, 2, "CONFIRMED"));
        var older = send(CHECKOUT_TOPIC, first, TestFacts.checkout(first, occurrence, 1, "OPEN"));
        send(CHECKOUT_TOPIC, gap, TestFacts.checkout(gap, occurrence, 1, "OPEN"));
        var skipped = send(CHECKOUT_TOPIC, gap, TestFacts.checkout(gap, occurrence, 3, "CANCELLED"));

        await(() -> committed(older) > older.offset() && committed(skipped) > skipped.offset());
        assertThat(version("checkout_projection", "checkout_id", first)).isEqualTo(2);
        assertThat(version("checkout_projection", "checkout_id", gap)).isEqualTo(3);

        UUID payment = UUID.randomUUID();
        var paid = send(PAYMENT_TOPIC, payment, TestFacts.payment(payment, gap, 2, "SUCCEEDED", 12000));
        await(() -> committed(paid) > paid.offset());
        assertThat(version("payment_projection", "payment_id", payment)).isEqualTo(2);
    }

    @Test
    void c_conflictAtTheSameVersionIsQuarantinedWithoutBlockingThePartition() throws Exception {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        var original = send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));
        var conflict = send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 1, "EXPIRED"));
        UUID neighbour = UUID.randomUUID();
        var healthy = send(
                CHECKOUT_TOPIC, conflict.partition(), neighbour, TestFacts.checkout(neighbour, occurrence, 1, "OPEN"));

        await(() -> committed(healthy) > healthy.offset());
        assertThat(original.partition()).isEqualTo(healthy.partition());
        assertThat(quarantined(conflict)).isEqualTo(1);
        assertThat(db.queryForObject(
                        "SELECT reason FROM messaging.quarantine WHERE topic=? AND partition_id=? AND offset_id=?",
                        String.class,
                        conflict.topic(),
                        conflict.partition(),
                        conflict.offset()))
                .contains("Different content");
        assertThat(db.queryForObject(
                        "SELECT resolution FROM reporting.checkout_projection WHERE checkout_id=?", String.class, checkout))
                .isEqualTo("OPEN");
        assertThat(version("checkout_projection", "checkout_id", neighbour)).isEqualTo(1);
        UUID diagnostic = diagnosticId(conflict);
        await(() -> published(diagnostic));
        assertThat(diagnostics()).contains(diagnostic);
    }

    @Test
    void d_malformedAndUnknownFieldFactsAreQuarantinedAndAcknowledged() throws Exception {
        UUID checkout = UUID.randomUUID();
        var garbage = send(CHECKOUT_TOPIC, checkout, "{not json".getBytes(StandardCharsets.UTF_8));
        String withExtra = new String(TestFacts.checkout(checkout, UUID.randomUUID(), 1, "OPEN"), StandardCharsets.UTF_8)
                .replaceFirst("\\{", "{\"extra\":true,");
        var unknown = send(CHECKOUT_TOPIC, checkout, withExtra.getBytes(StandardCharsets.UTF_8));
        UUID payment = UUID.randomUUID();
        var wrongKey = send(PAYMENT_TOPIC, UUID.randomUUID(), TestFacts.payment(payment, checkout, 1, "PENDING", 100));

        await(() -> committed(unknown) > unknown.offset() && committed(wrongKey) > wrongKey.offset());
        assertThat(quarantined(garbage)).isEqualTo(1);
        assertThat(quarantined(unknown)).isEqualTo(1);
        assertThat(quarantined(wrongKey)).isEqualTo(1);
        assertThat(db.queryForObject(
                        "SELECT count(*) FROM reporting.checkout_projection WHERE checkout_id=?", Long.class, checkout))
                .isZero();
    }

    @Test
    void e_failedQuarantineSaveRetriesWithoutAdvancingTheOffset() throws Exception {
        int partition = 0;
        db.execute("ALTER TABLE messaging.quarantine ADD CONSTRAINT injected_outage CHECK (partition_id <> " + partition
                + " OR topic <> '" + PAYMENT_TOPIC + "') NOT VALID");
        try {
            var poison = send(PAYMENT_TOPIC, partition, UUID.randomUUID(), "[]".getBytes(StandardCharsets.UTF_8));
            Thread.sleep(3000);
            assertThat(committed(poison)).isLessThanOrEqualTo(poison.offset());
            assertThat(quarantined(poison)).isZero();
            db.execute("ALTER TABLE messaging.quarantine DROP CONSTRAINT injected_outage");
            await(() -> committed(poison) > poison.offset());
            assertThat(quarantined(poison)).isEqualTo(1);
        } finally {
            db.execute("ALTER TABLE messaging.quarantine DROP CONSTRAINT IF EXISTS injected_outage");
        }
    }

    @Test
    void f_failedDiagnosticPublicationNeitherBlocksSourceProgressNorLosesTheDiagnostic() throws Exception {
        failSends.set(true);
        UUID checkout = UUID.randomUUID();
        var poison = send(CHECKOUT_TOPIC, 1, checkout, "{}".getBytes(StandardCharsets.UTF_8));
        UUID healthy = UUID.randomUUID();
        var successor = send(CHECKOUT_TOPIC, 1, healthy, TestFacts.checkout(healthy, UUID.randomUUID(), 1, "OPEN"));

        // The quarantine is durable, so the source offset moves on while the diagnostic waits in the outbox.
        await(() -> committed(successor) > successor.offset());
        assertThat(quarantined(poison)).isEqualTo(1);
        assertThat(version("checkout_projection", "checkout_id", healthy)).isEqualTo(1);
        UUID diagnostic = diagnosticId(poison);
        Thread.sleep(1000);
        assertThat(db.queryForObject(
                        "SELECT published_at IS NULL FROM messaging.outbox WHERE id=?", Boolean.class, diagnostic))
                .isTrue();
        verify(publisher, atLeastOnce())
                .send(ArgumentMatchers.<ProducerRecord<String, byte[]>>argThat(
                        r -> QUARANTINE_TOPIC.equals(r.topic()) && diagnostic.toString().equals(r.key())));

        failSends.set(false);
        await(() -> published(diagnostic));
        assertThat(diagnostics()).contains(diagnostic);
        assertThat(db.queryForObject(
                        "SELECT count(*) FROM messaging.outbox WHERE id=?", Long.class, diagnostic))
                .isEqualTo(1);
    }

    @Test
    void g_projectionDatabaseFailureRetriesOnlyItsPartition() throws Exception {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        db.execute("ALTER TABLE reporting.checkout_projection ADD CONSTRAINT injected_outage CHECK (checkout_id <> '"
                + checkout + "') NOT VALID");
        try {
            var blocked = send(CHECKOUT_TOPIC, 2, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));
            Thread.sleep(3000);
            assertThat(committed(blocked)).isLessThanOrEqualTo(blocked.offset());
            UUID other = UUID.randomUUID();
            var elsewhere = send(CHECKOUT_TOPIC, 0, other, TestFacts.checkout(other, occurrence, 1, "OPEN"));
            await(() -> committed(elsewhere) > elsewhere.offset());
            assertThat(quarantined(blocked)).isZero();
            db.execute("ALTER TABLE reporting.checkout_projection DROP CONSTRAINT injected_outage");
            await(() -> committed(blocked) > blocked.offset());
            assertThat(version("checkout_projection", "checkout_id", checkout)).isEqualTo(1);
        } finally {
            db.execute("ALTER TABLE reporting.checkout_projection DROP CONSTRAINT IF EXISTS injected_outage");
        }
    }

    @Test
    void h_offlineRebuildReplaysEverythingAndStillEndsAtTheNewerVersion() throws Exception {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));
        send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 2, "CONFIRMED"));
        var last = send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));
        await(() -> committed(last) > last.offset());
        await(() -> reports.list().freshness().status().equals("FRESH"));
        var before = reports.list();
        long quarantined = before.diagnostics().quarantinedCount();
        long diagnostics = db.queryForObject("SELECT count(*) FROM messaging.outbox", Long.class);

        // Offline rebuild, as scripts/reporting-rebuild.ps1 does it: stop, reset the group to earliest, truncate, start.
        var container = listeners.getListenerContainer("reporting-fact-listener");
        container.stop();
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            await(() -> admin.describeConsumerGroups(List.of(GROUP))
                    .all()
                    .get(10, TimeUnit.SECONDS)
                    .get(GROUP)
                    .members()
                    .isEmpty());
            var earliest = new HashMap<TopicPartition, org.apache.kafka.clients.admin.OffsetSpec>();
            for (String topic : List.of(CHECKOUT_TOPIC, PAYMENT_TOPIC)) {
                for (int p = 0; p < 3; p++) {
                    earliest.put(new TopicPartition(topic, p), org.apache.kafka.clients.admin.OffsetSpec.earliest());
                }
            }
            var reset = new HashMap<TopicPartition, org.apache.kafka.clients.consumer.OffsetAndMetadata>();
            admin.listOffsets(earliest).all().get(10, TimeUnit.SECONDS).forEach((tp, info) ->
                    reset.put(tp, new org.apache.kafka.clients.consumer.OffsetAndMetadata(info.offset())));
            admin.alterConsumerGroupOffsets(GROUP, reset).all().get(10, TimeUnit.SECONDS);
        }
        db.execute(Files.readString(Path.of("ops/rebuild.sql")));
        assertThat(reports.list().freshness().status()).isEqualTo("REBUILDING");
        assertThat(db.queryForObject("SELECT count(*) FROM reporting.checkout_projection", Long.class)).isZero();

        container.start();
        await(() -> reports.list().freshness().status().equals("FRESH"));
        assertThat(version("checkout_projection", "checkout_id", checkout)).isEqualTo(2);
        assertThat(db.queryForObject(
                        "SELECT resolution FROM reporting.checkout_projection WHERE checkout_id=?", String.class, checkout))
                .isEqualTo("CONFIRMED");
        assertThat(counter("booking", "stale_count")).isPositive();
        var after = reports.list();
        assertThat(after.occurrences()).isEqualTo(before.occurrences());
        assertThat(after.unattributed()).isEqualTo(before.unattributed());
        // Replayed poison re-inserts nothing and stages no second diagnostic.
        assertThat(after.diagnostics().quarantinedCount()).isEqualTo(quarantined);
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.outbox", Long.class)).isEqualTo(diagnostics);
    }

    @Test
    void i_stoppedProjectorWithABacklogTurnsStaleThenFreshAfterCatchingUp() throws Exception {
        await(() -> reports.list().freshness().status().equals("FRESH"));
        var container = listeners.getListenerContainer("reporting-fact-listener");
        container.stop();
        try {
            UUID payment = UUID.randomUUID();
            send(PAYMENT_TOPIC, payment, TestFacts.payment(payment, UUID.randomUUID(), 1, "PENDING", 700));
            await(() -> reports.list().freshness().payment().status().equals("STALE"));
            var stale = reports.list().freshness().payment();
            assertThat(stale.lagRecords()).isEqualTo(1);
            assertThat(stale.lagSeconds()).isGreaterThan(3);
        } finally {
            container.start();
        }
        await(() -> reports.list().freshness().status().equals("FRESH"));
        assertThat(reports.list().freshness().payment().lagRecords()).isZero();
    }

    /** Replay goes through the version fence: a quarantined fact applies once, and a stale one is ignored, not undone. */
    @Test
    void j_replayedFactsApplyThroughTheVersionFence() throws Exception {
        UUID checkout = UUID.randomUUID(), occurrence = UUID.randomUUID();
        long unresolved = reports.list().diagnostics().unresolvedQuarantinedCount();
        quarantineForReplay(9_000_001L, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));
        assertThat(reports.list().diagnostics().unresolvedQuarantinedCount()).isEqualTo(unresolved + 1);

        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.REPLAYED);
        assertThat(version("checkout_projection", "checkout_id", checkout)).isEqualTo(1);
        assertThat(reports.list().diagnostics().unresolvedQuarantinedCount()).isEqualTo(unresolved);

        var newer = send(CHECKOUT_TOPIC, checkout, TestFacts.checkout(checkout, occurrence, 2, "CONFIRMED"));
        await(() -> committed(newer) > newer.offset());
        long stale = counter("booking", "stale_count");
        quarantineForReplay(9_000_002L, checkout, TestFacts.checkout(checkout, occurrence, 1, "OPEN"));

        assertThat(replays.replayNext()).contains(QuarantineReplayService.Outcome.REPLAYED);
        assertThat(version("checkout_projection", "checkout_id", checkout)).isEqualTo(2);
        assertThat(counter("booking", "stale_count")).isEqualTo(stale + 1);
    }

    void quarantineForReplay(long offset, UUID key, byte[] raw) {
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason,"
                        + "replay_requested_at) VALUES (?,0,?,?,?,'Unsupported message',clock_timestamp())",
                CHECKOUT_TOPIC,
                offset,
                key.toString(),
                raw);
    }

    RecordMetadata send(String topic, UUID key, byte[] body) throws Exception {
        return producer.send(new ProducerRecord<>(topic, key.toString(), body)).get(10, TimeUnit.SECONDS);
    }

    RecordMetadata send(String topic, int partition, UUID key, byte[] body) throws Exception {
        return producer.send(new ProducerRecord<>(topic, partition, key.toString(), body)).get(10, TimeUnit.SECONDS);
    }

    long committed(RecordMetadata record) throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            var offset = admin.listConsumerGroupOffsets(GROUP)
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS)
                    .get(new TopicPartition(record.topic(), record.partition()));
            return offset == null ? -1 : offset.offset();
        }
    }

    long version(String table, String id, UUID value) {
        return db.queryForObject("SELECT version FROM reporting." + table + " WHERE " + id + "=?", Long.class, value);
    }

    long counter(String source, String column) {
        return db.queryForObject("SELECT " + column + " FROM reporting.source_status WHERE source=?", Long.class, source);
    }

    long quarantined(RecordMetadata record) {
        return db.queryForObject(
                "SELECT count(*) FROM messaging.quarantine WHERE topic=? AND partition_id=? AND offset_id=?",
                Long.class,
                record.topic(),
                record.partition(),
                record.offset());
    }

    static UUID diagnosticId(RecordMetadata record) {
        return UUID.nameUUIDFromBytes((record.topic() + ":" + record.partition() + ":" + record.offset())
                .getBytes(StandardCharsets.UTF_8));
    }

    boolean published(UUID diagnostic) {
        return Boolean.TRUE.equals(db.query(
                        "SELECT published_at IS NOT NULL FROM messaging.outbox WHERE id=?",
                        (r, n) -> r.getBoolean(1),
                        diagnostic)
                .stream()
                .findFirst()
                .orElse(false));
    }

    Set<UUID> diagnostics() {
        var ids = new HashSet<UUID>();
        try (var consumer = new KafkaConsumer<>(
                Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers(), "enable.auto.commit", false),
                new StringDeserializer(),
                new ByteArrayDeserializer())) {
            var partitions = List.of(
                    new TopicPartition(QUARANTINE_TOPIC, 0),
                    new TopicPartition(QUARANTINE_TOPIC, 1),
                    new TopicPartition(QUARANTINE_TOPIC, 2));
            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            var end = consumer.endOffsets(partitions);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (System.nanoTime() < deadline
                    && partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    ids.add(UUID.fromString(record.key()));
                }
            }
        }
        return ids;
    }

    static void await(Check condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            if (condition.ok()) {
                return;
            }
            Thread.sleep(100);
        }
        assertThat(condition.ok()).as("condition within 30 s").isTrue();
    }

    @FunctionalInterface
    interface Check {
        boolean ok() throws Exception;
    }
}
