package com.danven.ticketbooking.messaging;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.Path;

/**
 * The consumer start migration in every consuming service, from each service's source tree: it applies on top of the
 * previous version, validates, starts empty (so every existing position is adopted on first assignment), and rejects a
 * duplicate or negative start.
 */
class ConsumerStartMigrationIT {
    @ParameterizedTest
    @CsvSource({"booking,14,15,public", "inventory,4,5,public", "payment,5,6,payment", "reporting,2,3,reporting"})
    void startTableIsAddedEmptyAndRejectsInvalidStarts(String service, String previous, String next, String schema) {
        var migrations =
                Path.of(System.getProperty("repository.root"), "services", service, "src", "main", "resources", "db",
                                "migration")
                        .toAbsolutePath()
                        .normalize();
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source =
                    new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            var config =
                    Flyway.configure()
                            .dataSource(source)
                            .locations("filesystem:" + migrations)
                            .schemas(schema)
                            .defaultSchema(schema);
            config.target(previous).load().migrate();
            assertThat(db.queryForObject("SELECT to_regclass('messaging.consumer_start') IS NULL", Boolean.class))
                    .isTrue();

            assertThat(config.target(next).load().migrate().targetSchemaVersion).isEqualTo(next);
            config.load().validate();
            assertThat(db.queryForObject("SELECT count(*) FROM messaging.consumer_start", Long.class)).isZero();

            db.update(
                    "INSERT INTO messaging.consumer_start(group_id,topic,partition_id,initial_offset,adopted) VALUES"
                            + " ('g','t',0,0,false)");
            assertThatThrownBy(
                            () ->
                                    db.update(
                                            "INSERT INTO messaging.consumer_start(group_id,topic,partition_id,"
                                                    + "initial_offset,adopted) VALUES ('g','t',0,5,true)"))
                    .as("one start per group and partition")
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(
                            () ->
                                    db.update(
                                            "INSERT INTO messaging.consumer_start(group_id,topic,partition_id,"
                                                    + "initial_offset,adopted) VALUES ('g','t',1,-1,false)"))
                    .isInstanceOf(DataIntegrityViolationException.class);
        }
    }
}
