package com.danven.ticketbooking.messaging;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * The parking migration on populated messaging tables: Booking V13 to V14 and, because its messaging DDL is the same,
 * Inventory V3 to V4 from its source tree. Existing rows are unchanged, the parked table starts empty, and its states
 * keep a waiting row unresolved and a resolved row timestamped.
 */
class ParkingMigrationIT {
    static final List<String> TABLES =
            List.of(
                    "SELECT message_id,body_hash,processed_at,producer,aggregate_id,sequence FROM messaging.receipt"
                            + " ORDER BY message_id",
                    "SELECT * FROM messaging.stream_position ORDER BY producer,aggregate_id",
                    "SELECT id,stream_type,sequence,topic,body,published_at FROM messaging.outbox ORDER BY id",
                    "SELECT topic,partition_id,offset_id,encode(raw_body,'hex') AS raw_hex,reason,record_key,resolution"
                            + " FROM messaging.quarantine ORDER BY offset_id");

    @Test
    void bookingV14KeepsPopulatedMessagingRows() {
        verify(Flyway.configure().locations("classpath:db/migration"), "13", "14");
    }

    @Test
    void inventoryV4KeepsPopulatedMessagingRows() {
        var migrations =
                Path.of(System.getProperty("repository.root"), "services", "inventory", "src", "main", "resources", "db",
                                "migration")
                        .toAbsolutePath()
                        .normalize();
        verify(Flyway.configure().locations("filesystem:" + migrations).defaultSchema("public"), "3", "4");
    }

    private static void verify(FluentConfiguration config, String previous, String next) {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source =
                    new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            config.dataSource(source).target(previous).load().migrate();
            UUID aggregate = UUID.randomUUID();
            db.update(
                    "INSERT INTO messaging.receipt(message_id,body_hash,producer,aggregate_id,sequence) VALUES"
                            + " (?,'a','inventory:hold',?,1)",
                    UUID.randomUUID(),
                    aggregate);
            db.update(
                    "INSERT INTO messaging.stream_position(producer,aggregate_id,sequence,receipts_pruned_through)"
                            + " VALUES ('inventory:hold',?,3,2)",
                    aggregate);
            db.update(
                    "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body) VALUES"
                            + " (?,'occurrence',?,1,'t','{}')",
                    UUID.randomUUID(),
                    aggregate);
            db.update(
                    "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason) VALUES"
                            + " ('inventory.results.v1',0,7,?,decode('7b7d','hex'),'Unsupported message')",
                    aggregate.toString());
            List<List<Map<String, Object>>> before = TABLES.stream().map(db::queryForList).toList();

            assertThat(config.target(next).load().migrate().targetSchemaVersion).isEqualTo(next);
            config.load().validate();

            assertThat(TABLES.stream().map(db::queryForList).toList()).as("existing rows unchanged").isEqualTo(before);
            assertThat(db.queryForObject("SELECT count(*) FROM messaging.parked_message", Long.class)).isZero();
            String insert =
                    "INSERT INTO messaging.parked_message(message_id,body_hash,producer,aggregate_id,sequence,topic,"
                            + "partition_id,offset_id,raw_body,state,resolved_at) VALUES (?,'h','inventory:hold',?,5,"
                            + "'inventory.results.v1',0,9,decode('7b7d','hex'),?,%s)";
            db.update(insert.formatted("NULL"), UUID.randomUUID(), aggregate, "PARKED");
            db.update(insert.formatted("now()"), UUID.randomUUID(), aggregate, "APPLIED");
            assertThatThrownBy(() -> db.update(insert.formatted("now()"), UUID.randomUUID(), aggregate, "PARKED"))
                    .as("a waiting row is never resolved")
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> db.update(insert.formatted("NULL"), UUID.randomUUID(), aggregate, "APPLIED"))
                    .as("a resolved row records when")
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> db.update(insert.formatted("now()"), UUID.randomUUID(), aggregate, "SKIPPED"))
                    .as("no state skips a sequence")
                    .isInstanceOf(DataIntegrityViolationException.class);
        }
    }
}
