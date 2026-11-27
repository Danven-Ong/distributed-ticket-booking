package com.danven.payment;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/** Forward V2 on a populated V1 database preserves financial identities, bindings and versions. */
class PaymentMigrationIT {
    static final List<String> TABLES = List.of(
            "payment.checkout ORDER BY checkout_id",
            "payment.attempt ORDER BY id",
            "payment.refund ORDER BY id",
            "payment.command ORDER BY operation,request_key");

    @Test
    void v2PreservesPopulatedV1Data() {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            flyway(source).target("1").load().migrate();

            UUID checkout = UUID.randomUUID(), declined = UUID.randomUUID(), succeeded = UUID.randomUUID();
            UUID pendingCheckout = UUID.randomUUID(), pending = UUID.randomUUID(), refund = UUID.randomUUID();
            db.update("INSERT INTO payment.checkout(client_id,checkout_id,amount_minor,currency,hold_deadline)"
                    + " VALUES ('booking',?,12000,'SGD','2026-11-27T00:05:00Z'),('booking',?,500,'SGD','2026-11-27T00:06:00Z')",
                    checkout, pendingCheckout);
            db.update("INSERT INTO payment.attempt(id,client_id,checkout_id,status,version) VALUES (?,'booking',?,'PENDING',0)",
                    declined, checkout);
            db.update("UPDATE payment.attempt SET status='DECLINED',version=version+1 WHERE id=?", declined);
            db.update("INSERT INTO payment.attempt(id,client_id,checkout_id,previous_payment_id,status,version)"
                    + " VALUES (?,'booking',?,?,'PENDING',0)", succeeded, checkout, declined);
            db.update("UPDATE payment.attempt SET status='SUCCEEDED',version=1 WHERE id=?", succeeded);
            db.update("UPDATE payment.attempt SET status='REFUND_PENDING',version=2,action_required=TRUE,"
                    + "last_error='Financial recovery budget exhausted' WHERE id=?", succeeded);
            db.update("INSERT INTO payment.refund(id,payment_id) VALUES (?,?)", refund, succeeded);
            db.update("UPDATE payment.checkout SET current_payment_id=? WHERE checkout_id=?", succeeded, checkout);
            db.update("INSERT INTO payment.attempt(id,client_id,checkout_id,status,version,poll_count)"
                    + " VALUES (?,'booking',?,'PENDING',0,7)", pending, pendingCheckout);
            db.update("UPDATE payment.checkout SET current_payment_id=? WHERE checkout_id=?", pending, pendingCheckout);
            db.update("INSERT INTO payment.command(client_id,operation,request_key,binding,payment_id) VALUES"
                    + " ('booking','ATTEMPT',?,'b1',?),('booking','ATTEMPT',?,'b2',?),('booking','REFUND',?,'b3',?),"
                    + " ('booking','ATTEMPT',?,'b4',?)",
                    UUID.randomUUID().toString(), declined, UUID.randomUUID().toString(), succeeded,
                    UUID.randomUUID().toString(), succeeded, UUID.randomUUID().toString(), pending);
            var before = snapshot(db);

            var result = flyway(source).load().migrate();
            assertThat(result.targetSchemaVersion).isEqualTo("2");
            flyway(source).load().validate(); // V1 is unchanged

            assertThat(snapshot(db)).isEqualTo(before);
            assertThat(db.queryForObject("SELECT version FROM payment.attempt WHERE id=?", Long.class, succeeded))
                    .isEqualTo(2);
            for (String table : List.of("messaging.receipt", "messaging.outbox", "messaging.quarantine",
                    "messaging.stream_position", "messaging.outgoing_sequence", "payment.operation")) {
                assertThat(db.queryForObject("SELECT count(*) FROM " + table, Long.class)).as(table).isZero();
            }
            // V1 financial guards still apply after V2.
            assertThatThrownBy(() -> db.update("UPDATE payment.attempt SET status='PENDING' WHERE id=?", succeeded))
                    .hasMessageContaining("Invalid financial transition");
            // V2 outcomes are immutable once written.
            UUID operation = UUID.randomUUID();
            db.update("INSERT INTO payment.operation(id,client_id,checkout_id,kind,binding,outcome,payment_id)"
                    + " VALUES (?,'booking',?,'RequestPayment','b',?,?)", operation, checkout, "ACCEPTED", succeeded);
            assertThatThrownBy(() -> db.update("UPDATE payment.operation SET outcome='REJECTED' WHERE id=?", operation))
                    .hasMessageContaining("Immutable operation outcome");
            assertThatThrownBy(() -> db.update("INSERT INTO payment.operation(id,client_id,checkout_id,kind,binding,"
                    + "outcome) VALUES (?,'booking',?,'RequestPayment','b','REJECTED')", UUID.randomUUID(), checkout))
                    .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        }
    }

    private static org.flywaydb.core.api.configuration.FluentConfiguration flyway(
            javax.sql.DataSource source) {
        return Flyway.configure()
                .dataSource(source)
                .schemas("payment")
                .defaultSchema("payment")
                .locations("classpath:db/migration");
    }

    private static Map<String, List<Map<String, Object>>> snapshot(JdbcTemplate db) {
        var tables = new java.util.LinkedHashMap<String, List<Map<String, Object>>>();
        for (String table : TABLES) {
            tables.put(table, db.queryForList("SELECT * FROM " + table));
        }
        return tables;
    }
}
