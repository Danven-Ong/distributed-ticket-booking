package com.danven.ticketbooking.messaging;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.InvalidMessageException;
import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.MessagingCleanupService;
import com.danven.messaging.MessagingMaintenanceRepository;
import com.danven.messaging.MessagingRepository;
import com.danven.messaging.ParkedMessageRepository;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * The retention migration on populated messaging tables: Booking V12 to V13 and, because its messaging DDL is the same,
 * Inventory V2 to V3 from its source tree. Existing rows are unchanged, receipts written before it stay unprunable
 * (no stream identity), watermarks start at zero and quarantine rows start unresolved. Each stream's applied sequence
 * at upgrade becomes its legacy boundary, and receipts without a stream identity are refused from then on.
 */
class MessagingRetentionMigrationIT {
    static final List<String> TABLES =
            List.of(
                    "SELECT message_id,body_hash,processed_at FROM messaging.receipt ORDER BY message_id",
                    "SELECT producer,aggregate_id,sequence FROM messaging.stream_position ORDER BY producer,aggregate_id",
                    "SELECT id,stream_type,sequence,topic,body,published_at FROM messaging.outbox ORDER BY id",
                    "SELECT topic,partition_id,offset_id,encode(raw_body,'hex') AS raw_hex,reason FROM messaging.quarantine ORDER BY offset_id");

    @Test
    void bookingV13KeepsPopulatedMessagingRows() {
        verify(Flyway.configure().locations("classpath:db/migration"), "12", "13");
    }

    @Test
    void inventoryV3KeepsPopulatedMessagingRows() {
        verify(inventory(), "2", "3");
    }

    @Test
    void bookingLegacyReceiptsStillGuardTheirSequencesAfterNewerReceiptsArePruned() {
        legacySequencesStayGuarded(Flyway.configure().locations("classpath:db/migration"), "12", "13");
    }

    @Test
    void inventoryLegacyReceiptsStillGuardTheirSequencesAfterNewerReceiptsArePruned() {
        legacySequencesStayGuarded(inventory(), "2", "3");
    }

    private static FluentConfiguration inventory() {
        Path migrations =
                Path.of(System.getProperty("repository.root"), "services", "inventory", "src", "main", "resources", "db",
                                "migration")
                        .toAbsolutePath();
        return Flyway.configure().locations("filesystem:" + migrations).defaultSchema("public");
    }

    /**
     * A stream applied through sequence 10 before the upgrade, whose receipts carry no stream identity. After the
     * upgrade, sequence 11 is applied, ages out and is pruned, which moves the watermark past every legacy sequence.
     * Legacy sequences must still be decided by their retained receipts; only the pruned new-format sequence may skip.
     */
    private static void legacySequencesStayGuarded(FluentConfiguration config, String previous, String next) {
        String source = "inventory:hold";
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var dataSource =
                    new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(dataSource);
            config.dataSource(dataSource).target(previous).load().migrate();
            UUID aggregate = UUID.randomUUID();
            var legacy = new UUID[11];
            for (int i = 1; i <= 10; i++) {
                legacy[i] = UUID.randomUUID();
                db.update(
                        "INSERT INTO messaging.receipt(message_id,body_hash,processed_at) VALUES"
                                + " (?,?,now()-interval '30 days')",
                        legacy[i],
                        sha256(body(legacy[i])));
            }
            db.update(
                    "INSERT INTO messaging.stream_position(producer,aggregate_id,sequence) VALUES (?,?,10)",
                    source,
                    aggregate);
            config.target(next).load().migrate();

            var tx = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
            var receipts = new MessageReceiptService(new MessagingRepository(db, List.of()), tx, new ObjectMapper());
            var cleanup =
                    new MessagingCleanupService(
                            new MessagingMaintenanceRepository(db),
                            new ParkedMessageRepository(db),
                            tx,
                            new MessagingCleanupService.Settings(
                                    Duration.ofDays(8),
                                    Duration.ofDays(15),
                                    true,
                                    Duration.ofDays(30),
                                    true,
                                    500,
                                    Duration.ofSeconds(5)));
            var effects = new AtomicInteger();
            UUID eleventh = UUID.randomUUID();
            receipts.receive(body(eleventh), eleventh, source, aggregate, 11, effects::incrementAndGet);
            db.update("UPDATE messaging.receipt SET processed_at=now()-interval '16 days' WHERE message_id=?", eleventh);
            assertThat(cleanup.run().receipts()).as("only the new-format receipt is prunable").isEqualTo(1);
            assertThat(db.queryForObject(
                            "SELECT receipts_pruned_through FROM messaging.stream_position WHERE aggregate_id=?",
                            Long.class,
                            aggregate))
                    .as("the watermark now covers every legacy sequence")
                    .isEqualTo(11L);

            receipts.receive(body(legacy[5]), legacy[5], source, aggregate, 5, effects::incrementAndGet);
            assertThatThrownBy(
                            () ->
                                    receipts.receive(
                                            "conflict".getBytes(StandardCharsets.UTF_8),
                                            UUID.randomUUID(),
                                            source,
                                            aggregate,
                                            5,
                                            effects::incrementAndGet))
                    .as("a different message at a legacy sequence conflicts with its retained receipt")
                    .isInstanceOf(InvalidMessageException.class)
                    .hasMessageContaining("old stream sequence");
            receipts.receive(body(eleventh), eleventh, source, aggregate, 11, effects::incrementAndGet);

            assertThat(effects).as("only sequence 11 ever applied").hasValue(1);
            assertThat(db.queryForMap(
                            "SELECT sequence,legacy_through,expired_duplicate_count FROM messaging.stream_position"
                                    + " WHERE aggregate_id=?",
                            aggregate))
                    .as("the exact legacy copy is an ordinary duplicate; only the pruned copy of 11 is counted")
                    .containsEntry("sequence", 11L)
                    .containsEntry("legacy_through", 10L)
                    .containsEntry("expired_duplicate_count", 1L);
        }
    }

    private static byte[] body(UUID id) {
        return ("message " + id).getBytes(StandardCharsets.UTF_8);
    }

    private static String sha256(byte[] raw) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(raw));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private static void verify(FluentConfiguration config, String previous, String next) {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source =
                    new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            config.dataSource(source).target(previous).load().migrate();
            seed(db);
            var before = snapshot(db);

            assertThat(config.target(next).load().migrate().targetSchemaVersion).isEqualTo(next);
            config.load().validate();

            assertThat(snapshot(db)).as("existing rows unchanged").isEqualTo(before);
            assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt WHERE producer IS NULL", Long.class))
                    .as("legacy receipts carry no stream, so cleanup never prunes them")
                    .isEqualTo(2L);
            assertThat(db.queryForObject(
                            "SELECT sum(receipts_pruned_through)+sum(expired_duplicate_count) FROM messaging.stream_position",
                            Long.class))
                    .isZero();
            assertThat(db.queryForObject("SELECT legacy_through FROM messaging.stream_position", Long.class))
                    .as("the applied sequence at upgrade becomes the legacy boundary")
                    .isEqualTo(2L);
            assertThatThrownBy(
                            () ->
                                    db.update(
                                            "INSERT INTO messaging.receipt(message_id,body_hash) VALUES (?,'h')",
                                            UUID.randomUUID()))
                    .as("a previous service version cannot add receipts without a stream identity")
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThat(db.queryForObject(
                            "SELECT count(*) FROM messaging.quarantine WHERE resolved_at IS NULL AND record_key IS NULL",
                            Long.class))
                    .isEqualTo(1L);
            assertThatThrownBy(
                            () ->
                                    db.update(
                                            "INSERT INTO messaging.receipt(message_id,body_hash,producer) VALUES (?,'h','p')",
                                            UUID.randomUUID()))
                    .as("stream identity is all or nothing")
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> db.update("UPDATE messaging.quarantine SET resolution='DISCARDED'"))
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(
                            () ->
                                    db.update(
                                            "UPDATE messaging.quarantine SET resolution='DISCARDED',resolved_at=now(),"
                                                    + "replay_requested_at=now()"))
                    .isInstanceOf(DataIntegrityViolationException.class);
        }
    }

    private static void seed(JdbcTemplate db) {
        UUID aggregate = UUID.randomUUID();
        db.update(
                "INSERT INTO messaging.receipt(message_id,body_hash,processed_at) VALUES (?,'a',now()-interval '30 days'),"
                        + "(?,'b',now())",
                UUID.randomUUID(),
                UUID.randomUUID());
        db.update("INSERT INTO messaging.stream_position(producer,aggregate_id,sequence) VALUES ('inventory',?,2)", aggregate);
        db.update(
                "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body,published_at) VALUES"
                        + " (?,'occurrence',?,1,'t','{}',now()-interval '30 days'),(?,'occurrence',?,2,'t','{}',NULL)",
                UUID.randomUUID(),
                aggregate,
                UUID.randomUUID(),
                aggregate);
        db.update(
                "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,raw_body,reason) VALUES"
                        + " ('inventory.results.v1',0,7,decode('7b7d','hex'),'Unsupported message')");
    }

    private static List<List<java.util.Map<String, Object>>> snapshot(JdbcTemplate db) {
        return TABLES.stream().map(db::queryForList).toList();
    }
}
