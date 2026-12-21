package com.danven.ticketbooking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.OutboxRelayWorker;
import com.danven.ticketbooking.catalog.CatalogService;
import com.danven.ticketbooking.messaging.*;

import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Real broker, isolated stores and a separately built Inventory JVM; no Inventory classes on this classpath. */
@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
            "payment.worker.enabled=false",
            "catalog.operator-token=operator-fixture-token",
            "messaging.enabled=true",
            "messaging.security-protocol=PLAINTEXT",
            "messaging.compression-type=lz4"
        })
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.MethodName.class)
class CatalogMessagingIT {
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.2");
    static final PostgreSQLContainer inventoryDb =
            new PostgreSQLContainer("postgres:18.6-alpine")
                    .withUsername("inventory")
                    .withPassword("inventory-fixture-password");
    static Process inventory;
    static int inventoryPort;
    static JdbcTemplate inventorySql;

    @DynamicPropertySource
    static void services(DynamicPropertyRegistry properties) throws Exception {
        kafka.start();
        inventoryDb.start();
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(
                            List.of(
                                    new NewTopic("catalog.publications.v1", 3, (short) 1),
                                    new NewTopic("inventory.catalog-results.v1", 3, (short) 1),
                                    new NewTopic("inventory.commands.v1", 3, (short) 1),
                                    new NewTopic("inventory.results.v1", 3, (short) 1),
                                    new NewTopic("messaging.quarantine.v1", 3, (short) 1)))
                    .all()
                    .get(15, TimeUnit.SECONDS);
        }
        inventorySql =
                new JdbcTemplate(
                        new DriverManagerDataSource(
                                inventoryDb.getJdbcUrl(), inventoryDb.getUsername(), inventoryDb.getPassword()));
        inventoryPort = ServiceProcesses.port();
        inventory = startInventory();
        properties.add("messaging.bootstrap", kafka::getBootstrapServers);
    }

    static Process startInventory() throws Exception {
        return ServiceProcesses.start(
                "inventory",
                inventoryPort,
                Map.of(
                        "INVENTORY_DB_URL",
                        inventoryDb.getJdbcUrl(),
                        "INVENTORY_DB_USER",
                        inventoryDb.getUsername(),
                        "INVENTORY_DB_PASSWORD",
                        inventoryDb.getPassword(),
                        "INVENTORY_READ_TOKEN",
                        "read-fixture-token",
                        "MESSAGING_ENABLED",
                        "true",
                        "KAFKA_BOOTSTRAP",
                        kafka.getBootstrapServers(),
                        "KAFKA_SECURITY_PROTOCOL",
                        "PLAINTEXT"),
                "/actuator/health/readiness");
    }

    @Autowired JdbcTemplate db;
    @Autowired javax.sql.DataSource source;
    @Autowired ObjectMapper json;
    @Autowired CatalogService publications;
    @Autowired MessagingService messages;
    @Autowired org.springframework.kafka.config.KafkaListenerEndpointRegistry listeners;
    @Autowired OutboxRelayWorker relay;
    @Autowired TransactionTemplate tx;
    @LocalServerPort int port;

    @AfterAll
    void stop() {
        listeners.stop();
        relay.close();
        ServiceProcesses.stop(inventory);
        inventoryDb.stop();
        kafka.stop();
    }

    @Test
    void publicationCompletesAcrossProcessesAndFrozenTermsCannotDrift() throws Exception {
        UUID event = event();
        assertThat(http(port, "POST", "/internal/v1/catalog/publications/" + event, null).statusCode()).isEqualTo(401);
        var accepted = http(port, "POST", "/internal/v1/catalog/publications/" + event, "operator-fixture-token");
        assertThat(accepted.statusCode()).isEqualTo(202);
        await(() -> "INVENTORY_READY".equals(publications.status(event).status()));
        String hash = publications.status(event).contentHash();
        assertThat(http(inventoryPort, "GET", "/internal/v1/catalog/" + event, null).statusCode()).isEqualTo(401);
        var installed = http(inventoryPort, "GET", "/internal/v1/catalog/" + event, "read-fixture-token");
        assertThat(json.readTree(installed.body()).get("contentHash").asText()).isEqualTo(hash);
        assertThat(publications.publish(event).contentHash()).isEqualTo(hash);
        assertThatThrownBy(() -> db.update("UPDATE catalog.seat SET price_minor=42 WHERE occurrence_id=?", event))
                .hasMessageContaining("immutable");
        assertThatThrownBy(
                        () ->
                                db.update(
                                        "UPDATE catalog.event_occurrence SET starts_at=starts_at+interval '1 day' WHERE id=?",
                                        event))
                .hasMessageContaining("immutable");
        assertThat(
                        inventorySql.queryForObject(
                                "SELECT count(*) FROM information_schema.tables WHERE table_schema='booking'",
                                Integer.class))
                .isZero();
        assertThat(inventorySql.queryForObject("SELECT to_regclass('inventory.seat_inventory') IS NULL", Boolean.class))
                .isTrue();
        var message = publicationMessage(event);
        send("catalog.publications.v1", event, json.writeValueAsBytes(message));
        await(
                () ->
                        inventorySql.queryForObject(
                                        "SELECT count(*) FROM messaging.receipt WHERE message_id=?",
                                        Integer.class,
                                        message.messageId())
                                == 1);
        assertThat(
                        inventorySql.queryForObject(
                                "SELECT count(*) FROM inventory.catalog WHERE occurrence_id=?", Integer.class, event))
                .isEqualTo(1);
    }

    @Test
    void inventoryRestartCatchesUpWithoutAnotherPublicationOrAllocationAuthority() throws Exception {
        ServiceProcesses.stop(inventory);
        UUID event = event();
        publications.publish(event);
        await(
                () ->
                        db.queryForObject(
                                "SELECT published_at IS NOT NULL FROM messaging.outbox WHERE aggregate_id=?",
                                Boolean.class,
                                event));
        assertThat(publications.status(event).status()).isEqualTo("PUBLISHING");
        inventory = startInventory();
        await(() -> "INVENTORY_READY".equals(publications.status(event).status()));
    }

    @Test
    void relayStillSendsWhileEveryOtherConnectionIsTaken() throws Exception {
        var taken = new ArrayList<java.sql.Connection>();
        try {
            // Hold the whole pool, as a crowd of waiting customers does, before the next message is staged.
            for (int i = 0; i < 10; i++) {
                taken.add(source.getConnection());
            }
            assertThat(source.unwrap(com.zaxxer.hikari.HikariDataSource.class).getHikariPoolMXBean().getIdleConnections())
                    .isZero();
            try (var staging = taken.getFirst().createStatement()) {
                UUID id = UUID.randomUUID();
                staging.execute(
                        "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body) VALUES ('"
                                + id
                                + "','pool-fixture','"
                                + id
                                + "',1,'messaging.quarantine.v1','{}')");
                await(
                        () -> {
                            try (var rows =
                                    staging.executeQuery(
                                            "SELECT published_at IS NOT NULL FROM messaging.outbox WHERE id='"
                                                    + id
                                                    + "'")) {
                                return rows.next() && rows.getBoolean(1);
                            } catch (java.sql.SQLException failure) {
                                throw new IllegalStateException(failure);
                            }
                        });
            }
        } finally {
            for (var connection : taken) {
                connection.close();
            }
        }
    }

    @Test
    void poisonAndHashConflictAreDurablyQuarantinedAndDoNotInstallTerms() throws Exception {
        UUID event = UUID.randomUUID();
        send("catalog.publications.v1", event, "{broken".getBytes(StandardCharsets.UTF_8));
        await(
                () ->
                        inventorySql.queryForObject(
                                        "SELECT count(*) FROM messaging.quarantine WHERE convert_from(raw_body,'UTF8')='{broken'",
                                        Integer.class)
                                > 0);
        UUID valid = event();
        publications.publish(valid);
        await(() -> "INVENTORY_READY".equals(publications.status(valid).status()));
        Message m = publicationMessage(valid);
        var bad =
                new Message(
                        UUID.randomUUID(),
                        m.operationId(),
                        m.type(),
                        1,
                        "booking",
                        "occurrence",
                        valid,
                        2,
                        m.correlationId(),
                        m.causationId(),
                        m.occurredAt(),
                        new Payload(1, "0".repeat(64), m.payload().catalog(), null, null));
        send("catalog.publications.v1", valid, json.writeValueAsBytes(bad));
        await(
                () ->
                        inventorySql.queryForObject(
                                        "SELECT count(*) FROM messaging.quarantine WHERE reason='Catalog hash mismatch'",
                                        Integer.class)
                                > 0);
        assertThat(
                        inventorySql.queryForObject(
                                "SELECT content_hash FROM inventory.catalog WHERE occurrence_id=?",
                                String.class,
                                valid))
                .isEqualTo(m.payload().contentHash());
        assertThat(
                        inventorySql.queryForObject(
                                "SELECT count(*) FROM messaging.outbox WHERE topic='messaging.quarantine.v1'",
                                Integer.class))
                .isGreaterThanOrEqualTo(2);
    }

    @Test
    void receiptEffectsAndOutboxRollbackTogetherAndDuplicateCannotRepeatEffect() {
        UUID aggregate = UUID.randomUUID(), id = UUID.randomUUID();
        var message =
                new Message(
                        id,
                        id,
                        "Fixture",
                        1,
                        "inventory",
                        "occurrence",
                        aggregate,
                        1,
                        id,
                        id,
                        Instant.now(),
                        new Payload(1, "1".repeat(64), null, "ACCEPTED", null));
        byte[] raw = json.writeValueAsBytes(message);
        assertThatThrownBy(
                        () ->
                                messages.receive(
                                        raw,
                                        aggregate.toString(),
                                        "inventory",
                                        m -> {
                                            messages.enqueue(m, "fixture");
                                            throw new IllegalStateException("crash-before-commit");
                                        }))
                .isInstanceOf(IllegalStateException.class);
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt WHERE message_id=?", Integer.class, id))
                .isZero();
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.outbox WHERE id=?", Integer.class, id)).isZero();
        messages.receive(raw, aggregate.toString(), "inventory", m -> {});
        messages.receive(
                raw,
                aggregate.toString(),
                "inventory",
                m -> {
                    throw new AssertionError("Duplicate effect");
                });
        assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt WHERE message_id=?", Integer.class, id))
                .isEqualTo(1);
        var gap =
                new Message(
                        UUID.randomUUID(),
                        id,
                        "Fixture",
                        1,
                        "inventory",
                        "occurrence",
                        aggregate,
                        3,
                        id,
                        id,
                        Instant.now(),
                        message.payload());
        assertThatThrownBy(
                        () -> messages.receive(json.writeValueAsBytes(gap), aggregate.toString(), "inventory", m -> {}))
                .isInstanceOf(com.danven.messaging.SequenceGapException.class);
    }

    @Test
    void wrongReadinessBindingCannotOpenReadiness() {
        UUID event = event();
        publications.publish(event);
        Message original = publicationMessage(event);
        var message =
                new Message(
                        UUID.randomUUID(),
                        UUID.randomUUID(),
                        "CatalogInstallationResult",
                        1,
                        "inventory",
                        "occurrence",
                        event,
                        1,
                        original.correlationId(),
                        original.messageId(),
                        Instant.now(),
                        new Payload(1, original.payload().contentHash(), null, "ACCEPTED", null));
        assertThatThrownBy(() -> tx.executeWithoutResult(s -> publications.apply(message)))
                .isInstanceOf(Invalid.class)
                .hasMessageContaining("binding");
    }

    @Test
    void zContractFixtureInstallsAndStaleOrConflictingVersionsCannotReplaceIt() throws Exception {
        var fixture = ServiceProcesses.repositoryRoot().resolve("contracts/v1/catalog-published.example.json");
        var first = json.readValue(java.nio.file.Files.readString(fixture), Message.class);
        UUID event = first.aggregateId();
        send("catalog.publications.v1", event, json.writeValueAsBytes(first));
        await(
                () ->
                        inventorySql.queryForObject(
                                        "SELECT count(*) FROM inventory.catalog WHERE occurrence_id=?",
                                        Integer.class,
                                        event)
                                == 1);
        assertThat(
                        inventorySql.queryForObject(
                                "SELECT content_hash FROM inventory.catalog WHERE occurrence_id=?",
                                String.class,
                                event))
                .isEqualTo(first.payload().contentHash());
        var c = first.payload().catalog();
        var secondCatalog = new Catalog(event, 2, c.title(), c.venue(), c.startsAt(), c.currency(), 6, 300, c.seats());
        var second = versionMessage(first, secondCatalog, 2);
        send("catalog.publications.v1", event, json.writeValueAsBytes(second));
        await(
                () ->
                        inventorySql.queryForObject(
                                        "SELECT version FROM inventory.catalog WHERE occurrence_id=?",
                                        Long.class,
                                        event)
                                == 2);
        send("catalog.publications.v1", event, json.writeValueAsBytes(versionMessage(first, c, 3)));
        var conflict =
                new Catalog(event, 2, "Different title", c.venue(), c.startsAt(), c.currency(), 6, 300, c.seats());
        send("catalog.publications.v1", event, json.writeValueAsBytes(versionMessage(first, conflict, 4)));
        await(
                () ->
                        inventorySql.queryForObject(
                                        "SELECT count(*) FROM messaging.outbox WHERE aggregate_id=? AND sequence IN (3,4)",
                                        Integer.class,
                                        event)
                                == 2);
        assertThat(
                        inventorySql.queryForObject(
                                "SELECT content_hash FROM inventory.catalog WHERE occurrence_id=?",
                                String.class,
                                event))
                .isEqualTo(second.payload().contentHash());
        assertThat(
                        inventorySql.queryForList(
                                "SELECT body FROM messaging.outbox WHERE aggregate_id=? AND sequence IN (3,4) ORDER BY sequence",
                                String.class,
                                event))
                .anyMatch(s -> s.contains("STALE_VERSION"))
                .anyMatch(s -> s.contains("VERSION_HASH_CONFLICT"));
        var unsupported =
                new Message(
                        UUID.randomUUID(),
                        first.operationId(),
                        first.type(),
                        2,
                        "booking",
                        "occurrence",
                        event,
                        5,
                        first.correlationId(),
                        first.causationId(),
                        first.occurredAt(),
                        first.payload());
        send("catalog.publications.v1", event, json.writeValueAsBytes(unsupported));
        await(
                () ->
                        inventorySql.queryForObject(
                                        "SELECT count(*) FROM messaging.quarantine WHERE reason='Unsupported or invalid envelope'",
                                        Integer.class)
                                > 0);
    }

    private Message versionMessage(Message original, Catalog catalog, long sequence) {
        UUID id = UUID.randomUUID();
        return new Message(
                id,
                id,
                "CatalogPublished",
                1,
                "booking",
                "occurrence",
                catalog.occurrenceId(),
                sequence,
                id,
                id,
                Instant.now(),
                new Payload(catalog.version(), hash(json.writeValueAsString(catalog)), catalog, null, null));
    }

    private UUID event() {
        UUID id = UUID.randomUUID();
        db.update(
                "INSERT INTO catalog.event_occurrence VALUES (?,'Messaging concert','Test hall','2029-01-01T00:00:00Z','SGD')",
                id);
        db.update("INSERT INTO catalog.seat VALUES (?,?,'A1',10000)", id, UUID.randomUUID());
        return id;
    }

    @Test
    void publicationRejectsUnsupportedTermsBeforeFreezing() {
        UUID event = event();
        // The legacy database trims before its length check; the wire contract bounds the actual string.
        db.update("UPDATE catalog.event_occurrence SET title=? WHERE id=?", " " + "x".repeat(200), event);
        assertThatThrownBy(() -> publications.publish(event)).hasMessageContaining("wire limits");
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM catalog.publication WHERE occurrence_id=?", Integer.class, event))
                .isZero();
        assertThat(
                        db.queryForObject(
                                "SELECT count(*) FROM messaging.outbox WHERE aggregate_id=?", Integer.class, event))
                .isZero();
    }

    private Message publicationMessage(UUID event) {
        return json.readValue(
                db.queryForObject(
                        "SELECT body FROM messaging.outbox WHERE aggregate_id=? AND topic='catalog.publications.v1'",
                        String.class,
                        event),
                Message.class);
    }

    private void send(String topic, UUID key, byte[] body) throws Exception {
        try (var producer =
                new KafkaProducer<String, byte[]>(
                        Map.of(
                                "bootstrap.servers",
                                kafka.getBootstrapServers(),
                                "key.serializer",
                                StringSerializer.class,
                                "value.serializer",
                                ByteArraySerializer.class,
                                "compression.type",
                                "snappy"))) {
            producer.send(new ProducerRecord<>(topic, key.toString(), body)).get(10, TimeUnit.SECONDS);
        }
    }

    private HttpResponse<String> http(int targetPort, String method, String path, String token) throws Exception {
        var b =
                HttpRequest.newBuilder(URI.create("http://localhost:" + targetPort + path))
                        .timeout(Duration.ofSeconds(5))
                        .method(method, HttpRequest.BodyPublishers.noBody());
        if (token != null) b.header("Authorization", "Bearer " + token);
        try (var client = HttpClient.newHttpClient()) {
            return client.send(b.build(), HttpResponse.BodyHandlers.ofString());
        }
    }

    private static void await(BooleanSupplier condition) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(40);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) return;
            Thread.sleep(100);
        }
        assertThat(condition.getAsBoolean()).as("eventual completion within 40 seconds").isTrue();
    }
}
