package com.danven.ticketbooking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.MessagingRepository;
import com.danven.messaging.config.MessagingStoreAutoConfiguration;
import com.danven.ticketbooking.messaging.*;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;

/** Production Spring transport against real stores; fault handlers expose DB/offset boundaries without domain mocks. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class SpringKafkaTransportIT {
    final KafkaContainer kafka = fixedBroker();
    final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");
    final ObjectMapper json = new ObjectMapper();
    final String topic = "inventory.catalog-results.v1";
    final String group = "booking-catalog-v1";
    final AtomicInteger deliveries = new AtomicInteger();
    /** Aggregates the handler rejects as invalid, standing in for a consumer defect that a later deploy fixes. */
    final Set<UUID> defective = java.util.concurrent.ConcurrentHashMap.newKeySet();
    JdbcTemplate db;
    TransactionTemplate tx;
    AnnotationConfigApplicationContext context;

    static KafkaContainer fixedBroker() {
        try {
            int port = ServiceProcesses.port();
            return new KafkaContainer("apache/kafka:4.3.2")
                    .withCreateContainerCmdModifier(
                            command ->
                                    command.getHostConfig()
                                            .withPortBindings(
                                                    com.github.dockerjava.api.model.PortBinding.parse(
                                                            "127.0.0.1:" + port + ":9092")));
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot allocate stable broker test port", failure);
        }
    }

    @BeforeAll
    void start() throws Exception {
        kafka.start();
        postgres.start();
        var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        db = new JdbcTemplate(source);
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        db.execute("CREATE TABLE transport_effect(aggregate_id uuid PRIMARY KEY, effects integer NOT NULL)");
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(
                            List.of(
                                    new NewTopic(topic, 3, (short) 1),
                                    new NewTopic("messaging.quarantine.v1", 3, (short) 1)))
                    .all()
                    .get(20, TimeUnit.SECONDS);
        }
        startContext();
    }

    void startContext() {
        context = new AnnotationConfigApplicationContext();
        context.getBeanFactory()
                .setConversionService(
                        org.springframework.boot.convert.ApplicationConversionService.getSharedInstance());
        context.getEnvironment()
                .getPropertySources()
                .addFirst(
                        new MapPropertySource(
                                "transport-test",
                                Map.ofEntries(
                                        Map.entry("messaging.enabled", "true"),
                                        Map.entry("messaging.bootstrap", kafka.getBootstrapServers()),
                                        Map.entry("messaging.security-protocol", "PLAINTEXT"),
                                        Map.entry("messaging.group", group),
                                        Map.entry("messaging.input-topic", topic),
                                        Map.entry("messaging.session-timeout-ms", "6000"),
                                        Map.entry("messaging.heartbeat-interval-ms", "1000"),
                                        Map.entry("messaging.replay.initial-delay", "PT1S"),
                                        Map.entry("messaging.replay.interval", "PT1S"),
                                        // Longer than the 3 s the blocking assertions below wait, so they still see
                                        // the partition held; the parking test waits past it.
                                        Map.entry("messaging.parking.gap-grace", "PT8S"),
                                        Map.entry("messaging.parking.initial-delay", "PT1S"),
                                        Map.entry("messaging.parking.drain-interval", "PT1S"))));
        context.registerBean(JdbcTemplate.class, () -> db);
        context.registerBean(TransactionTemplate.class, () -> tx);
        context.registerBean(ObjectMapper.class, () -> json);
        context.registerBean(
                MessageHandler.class,
                () ->
                        message -> {
                            deliveries.incrementAndGet();
                            if (defective.contains(message.aggregateId())) {
                                throw new Invalid("Injected consumer defect");
                            }
                            db.update(
                                    "INSERT INTO transport_effect VALUES (?,1) ON CONFLICT(aggregate_id) DO UPDATE SET"
                                            + " effects=transport_effect.effects+1",
                                    message.aggregateId());
                        });
        context.register(
                MessagingStoreAutoConfiguration.class,
                com.danven.messaging.config.MessagingAutoConfiguration.class,
                MessagingService.class,
                KafkaMessageListener.class);
        context.refresh();
    }

    @AfterAll
    void stop() {
        if (context != null) {
            context.close();
        }
        postgres.stop();
        kafka.stop();
    }

    @Test
    void databaseFailureCannotAdvanceOffsetAndHealthyPartitionContinues() throws Exception {
        UUID broken = UUID.randomUUID(), healthy = UUID.randomUUID();
        // Fail just one aggregate via a DB constraint, leaving other partitions usable.
        db.execute(
                "ALTER TABLE transport_effect ADD CONSTRAINT injected_failure CHECK (aggregate_id <> '"
                        + broken
                        + "')");
        int before = deliveries.get();
        var rejected = send(message(broken, 1), 0);
        await(() -> deliveries.get() > before);
        var other = send(message(healthy, 1), 1);
        await(() -> effects(healthy) == 1);
        assertThat(effects(broken)).isZero();
        assertThat(committed(0)).isLessThanOrEqualTo(rejected.offset());
        db.execute("ALTER TABLE transport_effect DROP CONSTRAINT injected_failure");
        await(() -> effects(broken) == 1 && committed(0) > rejected.offset() && committed(1) > other.offset());
    }

    @Test
    void retainedRawClientReceiptReplaysSafelyAndSpringRestartKeepsOffsets() throws Exception {
        var registry = context.getBean(KafkaListenerEndpointRegistry.class);
        registry.stop();
        UUID aggregate = UUID.randomUUID();
        var original = message(aggregate, 1);
        var record = send(original, 0);
        // Raw-client DB commit followed by close without committing its Kafka bookmark.
        try (var raw =
                new KafkaConsumer<>(
                        Map.<String, Object>of(
                                "bootstrap.servers",
                                kafka.getBootstrapServers(),
                                "group.id",
                                group,
                                "enable.auto.commit",
                                false),
                        new StringDeserializer(),
                        new ByteArrayDeserializer())) {
            var partition = new TopicPartition(topic, 0);
            raw.assign(List.of(partition));
            raw.seek(partition, record.offset());
            AtomicBoolean applied = new AtomicBoolean();
            await(
                    () -> {
                        for (var incoming : raw.poll(Duration.ofMillis(100))) {
                            context.getBean(MessagingService.class)
                                    .receive(
                                            incoming.value(),
                                            incoming.key(),
                                            "inventory",
                                            m -> db.update("INSERT INTO transport_effect VALUES (?,1)", aggregate));
                            applied.set(true);
                        }
                        return applied.get();
                    });
        }
        registry.start();
        await(() -> committed(0) > record.offset());
        assertThat(effects(aggregate)).isEqualTo(1);
        long bookmark = committed(0);
        context.close();
        startContext();
        var duplicate = send(original, 0);
        await(() -> committed(0) > duplicate.offset());
        assertThat(committed(0)).isGreaterThanOrEqualTo(bookmark);
        assertThat(effects(aggregate)).isEqualTo(1);
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM messaging.receipt WHERE message_id=?",
                                Integer.class,
                                original.messageId()))
                .isEqualTo(1);
    }

    @Test
    void quarantineFailureBlocksSuccessorUntilDurableRepairButOtherPartitionProgresses() throws Exception {
        db.execute(
                "CREATE FUNCTION messaging.fail_test_quarantine() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE"
                        + " EXCEPTION 'injected quarantine outage'; END $$");
        db.execute(
                "CREATE TRIGGER fail_test_quarantine BEFORE INSERT ON messaging.quarantine FOR EACH ROW EXECUTE"
                        + " FUNCTION messaging.fail_test_quarantine()");
        UUID later = UUID.randomUUID(), healthy = UUID.randomUUID();
        var poison = sendBytes("{broken".getBytes(StandardCharsets.UTF_8), UUID.randomUUID(), 0);
        var successor = send(message(later, 1), 0);
        try {
            send(message(healthy, 1), 1);
            await(() -> effects(healthy) == 1);
            assertThat(effects(later)).isZero();
            assertThat(committed(0)).isLessThanOrEqualTo(poison.offset());
        } finally {
            db.execute("DROP TRIGGER fail_test_quarantine ON messaging.quarantine");
            db.execute("DROP FUNCTION messaging.fail_test_quarantine()");
        }
        await(() -> effects(later) == 1 && committed(0) > successor.offset());
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM messaging.quarantine WHERE topic=? AND partition_id=0 AND"
                                        + " offset_id=?",
                                Integer.class,
                                topic,
                                poison.offset()))
                .isEqualTo(1);
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM messaging.outbox WHERE topic='messaging.quarantine.v1'",
                                Integer.class))
                .isGreaterThanOrEqualTo(1);
    }

    /**
     * The repair gate with an expired original: sequence 1 exists only as a quarantine row left by an older binary, so
     * no offset reset can reach it. Its successor and an unrelated record behind it stay blocked until Replay applies
     * the stored bytes through the live listener path.
     */
    @Test
    void replayAppliesAnExpiredQuarantinedOriginalAndUnblocksItsPartition() throws Exception {
        UUID aggregate = UUID.randomUUID(), unrelated = UUID.randomUUID();
        var original = message(aggregate, 1);
        long missing = 1_000_000L + new Random().nextInt(1_000_000);
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason) VALUES"
                        + " (?,0,?,?,?,'Unsupported message handler')",
                topic,
                missing,
                aggregate.toString(),
                json.writeValueAsBytes(original));
        var successor = send(message(aggregate, 2), 0);
        var behind = send(message(unrelated, 1), 0);
        Thread.sleep(3000);
        assertThat(effects(aggregate) + effects(unrelated)).as("the gap blocks the whole partition").isZero();
        assertThat(committed(0)).isLessThanOrEqualTo(successor.offset());

        requestReplay(missing);

        await(() -> effects(aggregate) == 2 && effects(unrelated) == 1 && committed(0) > behind.offset());
        assertThat(resolution(missing)).isEqualTo("REPLAYED");
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM messaging.receipt WHERE message_id=?",
                                Integer.class,
                                original.messageId()))
                .as("applied with its original identity")
                .isEqualTo(1);

        // The same bytes quarantined again elsewhere replay as an exact duplicate: resolved, never reapplied.
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason) VALUES"
                        + " (?,0,?,?,?,'Unsupported message handler')",
                topic,
                missing + 1,
                aggregate.toString(),
                json.writeValueAsBytes(original));
        requestReplay(missing + 1);
        await(() -> "REPLAYED".equals(resolution(missing + 1)));
        assertThat(effects(aggregate)).isEqualTo(2);
    }

    /**
     * A record quarantined by a consumer defect whose Kafka copy has since been deleted below the log start: the
     * runbook's offset reset is impossible, and Replay after the fix still drains everything behind it.
     */
    @Test
    void replayRecoversAQuarantinedRecordAfterKafkaDeletedIt() throws Exception {
        UUID aggregate = UUID.randomUUID(), unrelated = UUID.randomUUID();
        defective.add(aggregate);
        var first = send(message(aggregate, 1), 0);
        await(() -> resolution(first.offset()) == null && quarantined(first.offset()));
        var successor = send(message(aggregate, 2), 0);
        var behind = send(message(unrelated, 1), 0);
        Thread.sleep(3000);
        assertThat(effects(aggregate) + effects(unrelated)).isZero();
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            var partition = new TopicPartition(topic, 0);
            admin.deleteRecords(Map.of(partition, RecordsToDelete.beforeOffset(successor.offset())))
                    .all()
                    .get(15, TimeUnit.SECONDS);
            long logStart =
                    admin.listOffsets(Map.of(partition, OffsetSpec.earliest()))
                            .partitionResult(partition)
                            .get(15, TimeUnit.SECONDS)
                            .offset();
            assertThat(logStart).as("the quarantined offset is gone from Kafka").isGreaterThan(first.offset());
        }

        defective.remove(aggregate);
        requestReplay(first.offset());

        await(() -> effects(aggregate) == 2 && effects(unrelated) == 1 && committed(0) > behind.offset());
        assertThat(resolution(first.offset())).isEqualTo("REPLAYED");
    }

    /**
     * Per-stream parking (M4.4 stage 4): a quarantined original no longer holds its partition. Once the gap outlives its
     * grace, the successors park and the unrelated record behind them applies; replaying the original then drains the
     * parked successors in sequence order, and nothing is skipped.
     */
    @Test
    void parkedStreamLetsUnrelatedTrafficPassAndReplayDrainsItInOrder() throws Exception {
        UUID aggregate = UUID.randomUUID(), unrelated = UUID.randomUUID();
        var original = message(aggregate, 1);
        long missing = 2_000_000L + new Random().nextInt(1_000_000);
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason) VALUES"
                        + " (?,0,?,?,?,'Unsupported message handler')",
                topic,
                missing,
                aggregate.toString(),
                json.writeValueAsBytes(original));
        send(message(aggregate, 2), 0);
        send(message(aggregate, 3), 0);
        var behind = send(message(unrelated, 1), 0);

        await(() -> effects(unrelated) == 1 && committed(0) > behind.offset());
        assertThat(effects(aggregate)).as("the blocked stream waits").isZero();
        assertThat(parked(aggregate, "PARKED")).isEqualTo(2);

        requestReplay(missing);

        await(() -> effects(aggregate) == 3 && parked(aggregate, "APPLIED") == 2);
        assertThat(resolution(missing)).isEqualTo("REPLAYED");
        assertThat(
                        db.queryForObject(
                                "SELECT sequence FROM messaging.stream_position WHERE aggregate_id=?",
                                Long.class,
                                aggregate))
                .isEqualTo(3);
    }

    /**
     * Finding F1's lossless repair: Kafka lost sequence 2, but the producer's outbox still holds it as published.
     * Marking that row unsent (what {@code messaging-quarantine.ps1 -Mode Resend} does) makes the relay send the same
     * bytes again; the consumer applies it as a late message and the parked successor drains. A second resend of an
     * applied message is an exact duplicate. This context's own outbox stands in for the producer's.
     */
    @Test
    void resendingAPublishedOriginalFillsTheGapAndASecondResendIsAnExactDuplicate() throws Exception {
        UUID aggregate = UUID.randomUUID();
        var lost = message(aggregate, 2);
        // Staged already published, in one transaction: committed unsent first, the relay could publish it before
        // it is marked, and then nothing would be lost (the CI flake of 12 December).
        tx.executeWithoutResult(s -> {
            context.getBean(MessagingRepository.class)
                    .enqueue(lost.messageId(), "occurrence", aggregate, 2, topic, json.writeValueAsString(lost));
            db.update("UPDATE messaging.outbox SET published_at=clock_timestamp() WHERE id=?", lost.messageId());
        });
        send(message(aggregate, 1), 1);
        send(message(aggregate, 3), 1);
        await(
                () -> effects(aggregate) == 1 && parked(aggregate, "PARKED") == 1,
                () -> "effects=" + effects(aggregate) + " parked=" + parked(aggregate, "PARKED"));

        resend(lost.messageId());
        await(() -> effects(aggregate) == 3 && parked(aggregate, "APPLIED") == 1);
        assertThat(published(lost.messageId())).isTrue();

        long before = committed(partitionOf(lost.messageId()));
        resend(lost.messageId());
        await(() -> published(lost.messageId()) && committed(partitionOf(lost.messageId())) > before);
        assertThat(effects(aggregate)).as("the second copy is an exact duplicate").isEqualTo(3);
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM messaging.receipt WHERE message_id=?",
                                Integer.class,
                                lost.messageId()))
                .isEqualTo(1);
    }

    void resend(UUID outboxId) {
        assertThat(
                        db.update(
                                "UPDATE messaging.outbox SET published_at=NULL,lease_id=NULL,lease_until=NULL WHERE id=?"
                                        + " AND published_at IS NOT NULL",
                                outboxId))
                .isEqualTo(1);
    }

    boolean published(UUID outboxId) {
        return db.queryForObject(
                "SELECT published_at IS NOT NULL FROM messaging.outbox WHERE id=?", Boolean.class, outboxId);
    }

    /** @return the partition Kafka's default partitioner picks for the relay's record (keyed by aggregate) */
    int partitionOf(UUID messageId) {
        String key =
                db.queryForObject("SELECT aggregate_id::text FROM messaging.outbox WHERE id=?", String.class, messageId);
        return org.apache.kafka.common.utils.Utils.toPositive(
                        org.apache.kafka.common.utils.Utils.murmur2(key.getBytes(StandardCharsets.UTF_8)))
                % 3;
    }

    int parked(UUID aggregate, String state) {
        return db.queryForObject(
                "SELECT count(*) FROM messaging.parked_message WHERE aggregate_id=? AND state=?",
                Integer.class,
                aggregate,
                state);
    }

    void requestReplay(long offset) {
        assertThat(
                        db.update(
                                "UPDATE messaging.quarantine SET replay_requested_at=clock_timestamp() WHERE topic=? AND"
                                        + " partition_id=0 AND offset_id=? AND resolved_at IS NULL",
                                topic,
                                offset))
                .isEqualTo(1);
    }

    boolean quarantined(long offset) {
        return db.queryForObject(
                "SELECT count(*) FROM messaging.quarantine WHERE topic=? AND partition_id=0 AND offset_id=?",
                Integer.class,
                topic,
                offset)
                == 1;
    }

    /** @return the row's resolution, or null while it is unresolved or absent */
    String resolution(long offset) {
        var rows =
                db.queryForList(
                        "SELECT resolution FROM messaging.quarantine WHERE topic=? AND partition_id=0 AND offset_id=?",
                        String.class,
                        topic,
                        offset);
        return rows.isEmpty() ? null : rows.getFirst();
    }

    @Test
    void missingAggregateTypeIsQuarantinedAndSuccessorOnSamePartitionProgresses() throws Exception {
        UUID poisonAggregate = UUID.randomUUID(), later = UUID.randomUUID();
        var valid = message(poisonAggregate, 1);
        var missingType =
                new Message(
                        valid.messageId(),
                        valid.operationId(),
                        valid.type(),
                        valid.schemaVersion(),
                        valid.producer(),
                        null,
                        valid.aggregateId(),
                        valid.sequence(),
                        valid.correlationId(),
                        valid.causationId(),
                        valid.occurredAt(),
                        valid.payload());
        var poison = send(missingType, 0);
        var successor = send(message(later, 1), 0);
        await(() -> effects(later) == 1 && committed(0) > successor.offset());
        assertThat(effects(poisonAggregate)).isZero();
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM messaging.quarantine WHERE topic=? AND partition_id=0 AND"
                                        + " offset_id=?",
                                Integer.class,
                                topic,
                                poison.offset()))
                .isEqualTo(1);
    }

    @Test
    void gapRequiresOriginalPredecessorAndTopicValidationRunsBeforeDuplicateDetection() throws Exception {
        UUID aggregate = UUID.randomUUID(), other = UUID.randomUUID();
        var second = send(message(aggregate, 2), 0);
        send(message(other, 1), 1);
        await(() -> effects(other) == 1);
        assertThat(effects(aggregate)).isZero();
        assertThat(committed(0)).isLessThanOrEqualTo(second.offset());
        var first = message(aggregate, 1);
        var messages = context.getBean(MessagingService.class);
        messages.receive(
                json.writeValueAsBytes(first),
                aggregate.toString(),
                "inventory",
                topic,
                m -> db.update("INSERT INTO transport_effect VALUES (?,1)", aggregate));
        await(() -> effects(aggregate) == 2 && committed(0) > second.offset());
        assertThatThrownBy(
                        () ->
                                messages.receive(
                                        json.writeValueAsBytes(first),
                                        aggregate.toString(),
                                        "inventory",
                                        "inventory.results.v1",
                                        m -> {
                                            throw new AssertionError("must reject before duplicate handling");
                                        }))
                .isInstanceOf(Invalid.class)
                .hasMessageContaining("source topic");
    }

    @Test
    void outboxKeepsExactBytesAndDrainsAfterBrokerOutage() throws Exception {
        var client = kafka.getDockerClient();
        UUID aggregate = UUID.randomUUID();
        String body = "{\"schemaVersion\":1, \"fixture\":\"retained exact bytes\"}";
        UUID id = UUID.randomUUID();
        client.pauseContainerCmd(kafka.getContainerId()).exec();
        try {
            tx.executeWithoutResult(
                    s ->
                            context.getBean(MessagingRepository.class)
                                    .enqueue(id, "quarantine", aggregate, 1, "messaging.quarantine.v1", body));
            await(
                    () ->
                            db.queryForObject(
                                    "SELECT lease_id IS NOT NULL FROM messaging.outbox WHERE id=?", Boolean.class, id));
            assertThat(
                            db.queryForObject(
                                    "SELECT published_at IS NULL FROM messaging.outbox WHERE id=?", Boolean.class, id))
                    .isTrue();
            // Require a failed send and its short retry lease, rather than merely observing a claim.
            await(
                    () ->
                            db.queryForObject(
                                    "SELECT lease_id IS NOT NULL AND lease_until < clock_timestamp()+interval '5"
                                            + " seconds' FROM messaging.outbox WHERE id=?",
                                    Boolean.class,
                                    id));
        } finally {
            client.unpauseContainerCmd(kafka.getContainerId()).exec();
        }
        client.restartContainerCmd(kafka.getContainerId()).exec();
        await(
                () ->
                        db.queryForObject(
                                "SELECT published_at IS NOT NULL FROM messaging.outbox WHERE id=?", Boolean.class, id));
        var config = new HashMap<String, Object>();
        config.put("bootstrap.servers", kafka.getBootstrapServers());
        config.put("group.id", "wire-verifier-" + id);
        config.put("auto.offset.reset", "earliest");
        config.put("enable.auto.commit", false);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new ByteArrayDeserializer())) {
            consumer.subscribe(List.of("messaging.quarantine.v1"));
            AtomicReference<byte[]> actual = new AtomicReference<>();
            await(
                    () -> {
                        for (var r : consumer.poll(Duration.ofMillis(100))) {
                            if (aggregate.toString().equals(r.key())) {
                                actual.set(r.value());
                            }
                        }
                        return actual.get() != null;
                    });
            assertThat(actual.get()).isEqualTo(body.getBytes(StandardCharsets.UTF_8));
        }
        assertThat(context.getBean(MessagingRepository.class).diagnostics().get("pending_count")).isEqualTo(0L);
    }

    Message message(UUID aggregate, long sequence) {
        UUID id = UUID.randomUUID();
        return new Message(
                id,
                id,
                "CatalogInstallationResult",
                1,
                "inventory",
                "occurrence",
                aggregate,
                sequence,
                id,
                id,
                Instant.now(),
                new Payload(1, "1".repeat(64), null, "ACCEPTED", null));
    }

    RecordMetadata send(Message message, int partition) throws Exception {
        return sendBytes(json.writeValueAsBytes(message), message.aggregateId(), partition);
    }

    RecordMetadata sendBytes(byte[] bytes, UUID aggregate, int partition) throws Exception {
        try (var producer =
                new KafkaProducer<>(
                        Map.of("bootstrap.servers", kafka.getBootstrapServers()),
                        new StringSerializer(),
                        new ByteArraySerializer())) {
            return producer.send(new ProducerRecord<>(topic, partition, aggregate.toString(), bytes))
                    .get(15, TimeUnit.SECONDS);
        }
    }

    int effects(UUID aggregate) {
        return db.queryForObject(
                "SELECT COALESCE(sum(effects),0) FROM transport_effect WHERE aggregate_id=?", Integer.class, aggregate);
    }

    long committed(int partition) {
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            var offset =
                    admin.listConsumerGroupOffsets(group)
                            .partitionsToOffsetAndMetadata()
                            .get(5, TimeUnit.SECONDS)
                            .get(new TopicPartition(topic, partition));
            return offset == null ? -1 : offset.offset();
        } catch (Exception failure) {
            throw new IllegalStateException(failure);
        }
    }

    void await(BooleanSupplier ready) throws Exception {
        await(ready, () -> "");
    }

    /** As {@link #await(BooleanSupplier)}, reporting {@code state} if it never converges. */
    void await(BooleanSupplier ready, java.util.function.Supplier<String> state) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (System.nanoTime() < deadline) {
            if (ready.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        assertThat(ready.getAsBoolean()).as("transport converges within 40 seconds %s", state.get()).isTrue();
    }
}
