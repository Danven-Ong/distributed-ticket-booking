package com.danven.reporting;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import org.flywaydb.core.api.configuration.FluentConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.List;
import java.util.UUID;

/** V2 on a populated V1 database: diagnostics outbox and quarantine rows unchanged, quarantine starts unresolved. */
class ReportingMigrationIT {
    @Test
    void v2KeepsPopulatedOutboxAndQuarantine() {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source =
                    new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            flyway(source).target("1").load().migrate();
            UUID diagnostic = UUID.randomUUID();
            db.update(
                    "INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body,published_at)"
                            + " VALUES (?,'quarantine',?,1,'messaging.quarantine.v1','{}',now()-interval '30 days')",
                    diagnostic,
                    diagnostic);
            db.update(
                    "INSERT INTO messaging.quarantine(topic,partition_id,offset_id,raw_body,reason)"
                            + " VALUES ('booking.facts.v1',2,9,decode('7b7d','hex'),'Conflicting fact')");
            var tables =
                    List.of(
                            "SELECT * FROM messaging.outbox",
                            "SELECT topic,partition_id,offset_id,encode(raw_body,'hex') AS raw_hex,reason,created_at FROM messaging.quarantine",
                            "SELECT source,topic,rebuild_started_at FROM reporting.source_status ORDER BY source");
            var before = tables.stream().map(db::queryForList).toList();

            assertThat(flyway(source).target("2").load().migrate().targetSchemaVersion).isEqualTo("2");
            flyway(source).target("2").load().validate();

            assertThat(tables.stream().map(db::queryForList).toList()).isEqualTo(before);
            assertThat(db.queryForObject("SELECT resolved_at IS NULL FROM messaging.quarantine", Boolean.class))
                    .isTrue();
            assertThat(db.queryForObject("SELECT to_regclass('messaging.receipt') IS NULL", Boolean.class))
                    .as("Reporting still has no receipts")
                    .isTrue();
            assertThatThrownBy(() -> db.update("UPDATE messaging.quarantine SET resolved_at=now()"))
                    .isInstanceOf(DataIntegrityViolationException.class);
        }
    }

    private static FluentConfiguration flyway(javax.sql.DataSource source) {
        return Flyway.configure()
                .dataSource(source)
                .schemas("reporting")
                .defaultSchema("reporting")
                .locations("classpath:db/migration");
    }
}
