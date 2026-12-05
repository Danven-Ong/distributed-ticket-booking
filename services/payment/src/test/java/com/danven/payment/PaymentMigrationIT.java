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

/**
 * Forward V2 and V3 on a populated V1 database preserve financial identities, bindings and versions; V3 stages one
 * PaymentFact per existing attempt with the same mapping as live staging.
 */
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

            var seed = seed(db);
            UUID checkout = seed.checkout(), succeeded = seed.succeeded();
            var before = snapshot(db);

            var result = flyway(source).target("2").load().migrate();
            assertThat(result.targetSchemaVersion).isEqualTo("2");
            flyway(source).target("2").load().validate(); // V1 is unchanged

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

    record Seed(UUID checkout, UUID declined, UUID succeeded, UUID pendingCheckout, UUID pending, UUID refund) {}

    /** Populated V1 data: a declined predecessor, a refund-pending successor needing attention, a pending attempt. */
    private static Seed seed(JdbcTemplate db) {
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
        return new Seed(checkout, declined, succeeded, pendingCheckout, pending, refund);
    }

    @Test
    void v3BackfillsOneFactPerAttemptMatchingLiveMapping() throws Exception {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            flyway(source).target("2").load().migrate();
            var seed = seed(db);
            var before = snapshot(db);

            assertThat(flyway(source).target("3").load().migrate().targetSchemaVersion).isEqualTo("3");
            flyway(source).target("3").load().validate(); // V1 and V2 are unchanged
            assertThat(snapshot(db)).isEqualTo(before);

            var json = new tools.jackson.databind.ObjectMapper();
            var facts = db.queryForList(
                    "SELECT aggregate_id,sequence,topic,body FROM messaging.outbox WHERE stream_type='payment-facts'");
            assertThat(facts).hasSize(3);
            for (var row : facts) {
                assertThat(row.get("sequence")).isEqualTo(1L);
                assertThat(row.get("topic")).isEqualTo(com.danven.payment.messaging.PaymentFactContracts.TOPIC);
                var m = json.readValue((String) row.get("body"),
                        com.danven.payment.messaging.PaymentFactContracts.Message.class);
                assertThat(m.aggregateId()).isEqualTo(row.get("aggregate_id")).isEqualTo(m.payload().paymentId());
                assertThat(m.messageId()).isEqualTo(m.operationId()).isEqualTo(m.causationId());
                assertThat(List.of(m.type(), m.producer(), m.aggregateType())).containsExactly("PaymentFact", "payment", "payment");
                assertThat(m.correlationId()).isEqualTo(m.payload().checkoutId());
                var view = db.queryForObject("""
                        SELECT a.checkout_id,a.previous_payment_id,c.amount_minor,c.currency,c.hold_deadline,a.status,
                          a.version,a.action_required,r.id AS refund_id
                        FROM payment.attempt a JOIN payment.checkout c USING(client_id,checkout_id)
                        LEFT JOIN payment.refund r ON r.payment_id=a.id WHERE a.id=?""",
                        (rs, n) -> new PaymentView(rs.getObject(1, UUID.class), m.aggregateId(), rs.getObject(2, UUID.class),
                                rs.getLong(3), rs.getString(4), rs.getObject(5, java.time.OffsetDateTime.class).toInstant(),
                                rs.getString(6), rs.getLong(7), rs.getBoolean(8), rs.getObject(9, UUID.class)),
                        m.aggregateId());
                assertThat(m.payload()).isEqualTo(PaymentFactOutbox.fact(view));
            }
            var refundPending = facts.stream().map(r -> (String) r.get("body"))
                    .map(b -> json.readValue(b, com.danven.payment.messaging.PaymentFactContracts.Message.class).payload())
                    .filter(f -> f.paymentId().equals(seed.succeeded())).findFirst().orElseThrow();
            assertThat(refundPending.status()).isEqualTo("REFUND_PENDING");
            assertThat(refundPending.capturedMinor()).isEqualTo(12000);
            assertThat(refundPending.refundedMinor()).isZero();
            assertThat(refundPending.refundId()).isEqualTo(seed.refund());
            // Live staging continues each stream at version 2.
            assertThat(db.queryForList("SELECT sequence FROM messaging.outgoing_sequence WHERE stream_type='payment-facts'",
                    Long.class)).containsOnly(1L).hasSize(3);
        }
    }

    @Test
    void v4KeepsPopulatedMessagingRowsAndLeavesLegacyReceiptsUnprunable() {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            flyway(source).target("3").load().migrate();
            UUID checkout = UUID.randomUUID();
            db.update("INSERT INTO messaging.receipt(message_id,body_hash,processed_at) VALUES (?,'a',now()-interval '30 days')",
                    UUID.randomUUID());
            db.update("INSERT INTO messaging.stream_position(producer,aggregate_id,sequence) VALUES ('booking:checkout',?,4)",
                    checkout);
            db.update("INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body,published_at)"
                    + " VALUES (?,'payment-checkout',?,1,'payment.results.v1','{}',now()-interval '30 days')",
                    UUID.randomUUID(), checkout);
            db.update("INSERT INTO messaging.quarantine(topic,partition_id,offset_id,raw_body,reason)"
                    + " VALUES ('payment.commands.v1',1,3,decode('7b7d','hex'),'Invalid message JSON')");
            var messaging = List.of(
                    "SELECT message_id,body_hash,processed_at FROM messaging.receipt",
                    "SELECT producer,aggregate_id,sequence FROM messaging.stream_position",
                    "SELECT id,sequence,body,published_at FROM messaging.outbox",
                    "SELECT topic,partition_id,offset_id,encode(raw_body,'hex') AS raw_hex,reason FROM messaging.quarantine");
            var before = messaging.stream().map(db::queryForList).toList();
            var financial = snapshot(db);

            assertThat(flyway(source).target("4").load().migrate().targetSchemaVersion).isEqualTo("4");
            flyway(source).target("4").load().validate();

            assertThat(messaging.stream().map(db::queryForList).toList()).isEqualTo(before);
            assertThat(snapshot(db)).isEqualTo(financial);
            assertThat(db.queryForObject("SELECT count(*) FROM messaging.receipt WHERE producer IS NULL", Long.class))
                    .isEqualTo(1L);
            assertThat(db.queryForObject("SELECT receipts_pruned_through FROM messaging.stream_position", Long.class))
                    .isZero();
            assertThat(db.queryForObject("SELECT legacy_through FROM messaging.stream_position", Long.class))
                    .as("sequences applied before the upgrade keep legacy receipts")
                    .isEqualTo(4L);
            assertThatThrownBy(() -> db.update("INSERT INTO messaging.receipt(message_id,body_hash) VALUES (?,'h')",
                            UUID.randomUUID()))
                    .as("a previous Payment version cannot add receipts without a stream identity")
                    .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
            assertThat(db.queryForObject("SELECT resolved_at IS NULL FROM messaging.quarantine", Boolean.class)).isTrue();
        }
    }

    @Test
    void v5AddsAnEmptyParkingTableAndKeepsPopulatedMessagingRows() {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            flyway(source).target("4").load().migrate();
            UUID checkout = UUID.randomUUID();
            db.update("INSERT INTO messaging.receipt(message_id,body_hash,producer,aggregate_id,sequence)"
                    + " VALUES (?,'a','booking:payment-checkout',?,1)", UUID.randomUUID(), checkout);
            db.update("INSERT INTO messaging.stream_position(producer,aggregate_id,sequence)"
                    + " VALUES ('booking:payment-checkout',?,1)", checkout);
            db.update("INSERT INTO messaging.quarantine(topic,partition_id,offset_id,record_key,raw_body,reason)"
                    + " VALUES ('payment.commands.v1',1,3,?,decode('7b7d','hex'),'Invalid message JSON')",
                    checkout.toString());
            var messaging = List.of(
                    "SELECT * FROM messaging.receipt",
                    "SELECT * FROM messaging.stream_position",
                    "SELECT topic,partition_id,offset_id,record_key,encode(raw_body,'hex') AS raw_hex FROM messaging.quarantine");
            var before = messaging.stream().map(db::queryForList).toList();
            var financial = snapshot(db);

            assertThat(flyway(source).target("5").load().migrate().targetSchemaVersion).isEqualTo("5");
            flyway(source).target("5").load().validate();

            assertThat(messaging.stream().map(db::queryForList).toList()).isEqualTo(before);
            assertThat(snapshot(db)).isEqualTo(financial);
            assertThat(db.queryForObject("SELECT count(*) FROM messaging.parked_message", Long.class)).isZero();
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
