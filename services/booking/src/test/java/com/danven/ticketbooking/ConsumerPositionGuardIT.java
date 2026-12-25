package com.danven.ticketbooking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.config.MessagingStoreAutoConfiguration;
import com.danven.messaging.consumer.ConsumerPositionGuard;
import com.danven.messaging.consumer.MessagingListenerHealthIndicator;
import com.danven.ticketbooking.messaging.*;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.boot.health.contributor.Status;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/**
 * Start positions under {@code auto.offset.reset=none} against a real broker: a new group starts at the log start, an
 * existing position is adopted, and a position Kafka can no longer serve is refused, visibly, with nothing skipped.
 * Each test owns one partition of the topic and its own consumer group.
 */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class ConsumerPositionGuardIT {
    final KafkaContainer kafka = SpringKafkaTransportIT.fixedBroker();
    final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");
    final ObjectMapper json = new ObjectMapper();
    final String topic = "inventory.catalog-results.v1";
    JdbcTemplate db;
    TransactionTemplate tx;
    AnnotationConfigApplicationContext context;

    @BeforeAll
    void start() throws Exception {
        kafka.start();
        postgres.start();
        var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        db = new JdbcTemplate(source);
        tx = new TransactionTemplate(new DataSourceTransactionManager(source));
        Flyway.configure().dataSource(source).locations("classpath:db/migration").load().migrate();
        db.execute("CREATE TABLE transport_effect(aggregate_id uuid PRIMARY KEY, effects integer NOT NULL)");
        try (var admin = admin()) {
            admin.createTopics(
                            List.of(new NewTopic(topic, 5, (short) 1), new NewTopic("messaging.quarantine.v1", 1, (short) 1)))
                    .all()
                    .get(20, TimeUnit.SECONDS);
        }
    }

    @AfterEach
    void stopContext() {
        if (context != null) {
            context.close();
            context = null;
        }
    }

    @AfterAll
    void stop() {
        postgres.stop();
        kafka.stop();
    }

    @Test
    void newGroupStartsAtTheLogStartAndRecordsWhere() throws Exception {
        UUID early = UUID.randomUUID();
        send(message(early, 1), 0);
        startContext("guard-new", "PT30S");
        await(() -> effects(early) == 1);
        assertThat(db.queryForList(
                        "SELECT partition_id||':'||adopted FROM messaging.consumer_start WHERE group_id='guard-new'"
                                + " ORDER BY partition_id",
                        String.class))
                .containsExactly("0:false", "1:false", "2:false", "3:false", "4:false");
        assertThat(health()).isEqualTo(Status.UP);
    }

    @Test
    void existingPositionIsAdoptedAndNotReplayed() throws Exception {
        UUID before = UUID.randomUUID(), after = UUID.randomUUID();
        send(message(before, 1), 1);
        commitAtLogEnd("guard-adopt");
        startContext("guard-adopt", "PT30S");
        send(message(after, 1), 1);
        await(() -> effects(after) == 1);
        assertThat(effects(before)).as("records before the saved position are not replayed").isZero();
        assertThat(db.queryForObject(
                        "SELECT adopted FROM messaging.consumer_start WHERE group_id='guard-adopt' AND partition_id=1",
                        Boolean.class))
                .isTrue();
    }

    @Test
    void recordsDeletedWhileStoppedRefuseThePartitionUntilTheLossIsAcknowledged() throws Exception {
        String group = "guard-lost";
        UUID aggregate = UUID.randomUUID(), other = UUID.randomUUID();
        startContext(group, "PT2S");
        send(message(aggregate, 1), 2);
        await(() -> effects(aggregate) == 1);
        await(() -> committed(group, 2) >= 0);
        long saved = committed(group, 2);
        stopContext();

        send(message(aggregate, 2), 2);
        var third = send(message(aggregate, 3), 2);
        deleteBefore(2, third.offset());
        startContext(group, "PT2S");
        send(message(other, 1), 3);
        await(() -> effects(other) == 1);
        await(() -> refused(group, 2));
        Thread.sleep(3000);
        assertThat(effects(aggregate)).as("nothing past the gap is applied").isEqualTo(1);
        assertThat(committed(group, 2)).as("the refused position is left as it was").isEqualTo(saved);
        assertThat(health()).isEqualTo(Status.DOWN);
        stopContext();

        // What messaging-offsets.ps1 Reset -AcknowledgeLoss does: move the stopped group to the log start.
        try (var admin = admin()) {
            admin.alterConsumerGroupOffsets(
                            group, Map.of(new TopicPartition(topic, 2), new OffsetAndMetadata(third.offset())))
                    .all()
                    .get(15, TimeUnit.SECONDS);
        }
        startContext(group, "PT2S");
        await(() -> parked(aggregate) == 1);
        assertThat(effects(aggregate)).as("the lost sequence 2 is now a visible parked gap, never skipped").isEqualTo(1);
        assertThat(health()).isEqualTo(Status.UP);
    }

    @Test
    void savedPositionDeletedAfterConsumingIsRefused() throws Exception {
        String group = "guard-expired";
        UUID aggregate = UUID.randomUUID();
        startContext(group, "PT30S");
        send(message(aggregate, 1), 3);
        await(() -> effects(aggregate) == 1 && committed(group, 3) >= 0);
        stopContext();
        try (var admin = admin()) {
            admin.deleteConsumerGroupOffsets(group, Set.of(new TopicPartition(topic, 3)))
                    .all()
                    .get(15, TimeUnit.SECONDS);
        }
        send(message(aggregate, 2), 3);
        startContext(group, "PT30S");
        await(() -> refused(group, 3));
        Thread.sleep(3000);
        assertThat(effects(aggregate)).as("not replayed from the log start, not skipped to the end").isEqualTo(1);
        assertThat(health()).isEqualTo(Status.DOWN);
    }

    @Test
    void blockedPartitionThatFallsBelowTheLogStartIsRefusedByTheClient() throws Exception {
        String group = "guard-blocked";
        UUID blocked = UUID.randomUUID(), behind = UUID.randomUUID();
        startContext(group, "PT1H");
        var waiting = send(message(blocked, 2), 4);
        send(message(behind, 1), 4);
        await(() -> committed(group, 4) == waiting.offset());
        deleteBefore(4, waiting.offset() + 1);
        await(() -> refused(group, 4));
        assertThat(effects(behind)).as("the record behind the deleted one is not skipped to").isZero();
        assertThat(health()).isEqualTo(Status.DOWN);
    }

    void startContext(String group, String grace) {
        context = new AnnotationConfigApplicationContext();
        context.getBeanFactory()
                .setConversionService(
                        org.springframework.boot.convert.ApplicationConversionService.getSharedInstance());
        context.getEnvironment()
                .getPropertySources()
                .addFirst(
                        new MapPropertySource(
                                "guard-test",
                                Map.ofEntries(
                                        Map.entry("messaging.enabled", "true"),
                                        Map.entry("messaging.bootstrap", kafka.getBootstrapServers()),
                                        Map.entry("messaging.security-protocol", "PLAINTEXT"),
                                        Map.entry("messaging.group", group),
                                        Map.entry("messaging.input-topic", topic),
                                        Map.entry("messaging.session-timeout-ms", "6000"),
                                        Map.entry("messaging.heartbeat-interval-ms", "1000"),
                                        Map.entry("messaging.parking.gap-grace", grace),
                                        Map.entry("messaging.parking.initial-delay", "PT1S"),
                                        Map.entry("messaging.parking.drain-interval", "PT1S"))));
        context.registerBean(JdbcTemplate.class, () -> db);
        context.registerBean(TransactionTemplate.class, () -> tx);
        context.registerBean(ObjectMapper.class, () -> json);
        context.registerBean(
                MessageHandler.class,
                () ->
                        message ->
                                db.update(
                                        "INSERT INTO transport_effect VALUES (?,1) ON CONFLICT(aggregate_id) DO UPDATE"
                                                + " SET effects=transport_effect.effects+1",
                                        message.aggregateId()));
        context.register(
                MessagingStoreAutoConfiguration.class,
                com.danven.messaging.config.MessagingAutoConfiguration.class,
                MessagingService.class,
                KafkaMessageListener.class);
        context.refresh();
    }

    boolean refused(String group, int partition) {
        return context.getBean(ConsumerPositionGuard.class).refusals().containsKey(group + "/" + topic + "-" + partition);
    }

    Status health() {
        return context.getBean(MessagingListenerHealthIndicator.class).health().getStatus();
    }

    void commitAtLogEnd(String group) throws Exception {
        try (var admin = admin()) {
            var partitions = new HashMap<TopicPartition, OffsetSpec>();
            for (int p = 0; p < 5; p++) {
                partitions.put(new TopicPartition(topic, p), OffsetSpec.latest());
            }
            var ends = admin.listOffsets(partitions).all().get(15, TimeUnit.SECONDS);
            var offsets = new HashMap<TopicPartition, OffsetAndMetadata>();
            ends.forEach((partition, end) -> offsets.put(partition, new OffsetAndMetadata(end.offset())));
            admin.alterConsumerGroupOffsets(group, offsets).all().get(15, TimeUnit.SECONDS);
        }
    }

    void deleteBefore(int partition, long offset) throws Exception {
        try (var admin = admin()) {
            admin.deleteRecords(Map.of(new TopicPartition(topic, partition), RecordsToDelete.beforeOffset(offset)))
                    .all()
                    .get(15, TimeUnit.SECONDS);
        }
    }

    Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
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
        try (var producer =
                new KafkaProducer<>(
                        Map.of("bootstrap.servers", kafka.getBootstrapServers()),
                        new StringSerializer(),
                        new ByteArraySerializer())) {
            return producer.send(
                            new ProducerRecord<>(
                                    topic, partition, message.aggregateId().toString(), json.writeValueAsBytes(message)))
                    .get(15, TimeUnit.SECONDS);
        }
    }

    int effects(UUID aggregate) {
        return db.queryForObject(
                "SELECT COALESCE(sum(effects),0) FROM transport_effect WHERE aggregate_id=?", Integer.class, aggregate);
    }

    int parked(UUID aggregate) {
        return db.queryForObject(
                "SELECT count(*) FROM messaging.parked_message WHERE aggregate_id=? AND state='PARKED'",
                Integer.class,
                aggregate);
    }

    long committed(String group, int partition) {
        try (var admin = admin()) {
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
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (System.nanoTime() < deadline) {
            if (ready.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        assertThat(ready.getAsBoolean()).as("converges within 40 seconds").isTrue();
    }
}
