package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.nio.file.*;
import java.util.*;

/** Exercises an already-applied V5, financial export/import and forward-only booking upgrade without resetting data. */
class CheckoutUpgradeIT {
    @Test
    void preservesLegacyIdsBookingAndPriceSnapshotWhileTransferringFinancialOwnership() throws Exception {
        try (var booking = new PostgreSQLContainer("postgres:18.6-alpine");
                var payment = new PostgreSQLContainer("postgres:18.6-alpine")) {
            booking.start();
            payment.start();
            var bSource =
                    new DriverManagerDataSource(booking.getJdbcUrl(), booking.getUsername(), booking.getPassword());
            var pSource =
                    new DriverManagerDataSource(payment.getJdbcUrl(), payment.getUsername(), payment.getPassword());
            Flyway.configure().dataSource(bSource).target("5").load().migrate();
            Flyway.configure()
                    .dataSource(pSource)
                    .locations(
                            "filesystem:"
                                    + ServiceProcesses.repositoryRoot()
                                            .resolve("services/payment/src/main/resources/db/migration"))
                    .schemas("payment")
                    .defaultSchema("payment")
                    .load()
                    .migrate();
            var b = new JdbcTemplate(bSource);
            var p = new JdbcTemplate(pSource);
            UUID account = UUID.randomUUID(),
                    event = UUID.randomUUID(),
                    seat = UUID.randomUUID(),
                    hold = UUID.randomUUID(),
                    checkout = UUID.randomUUID(),
                    attempt = UUID.randomUUID(),
                    confirmed = UUID.randomUUID();
            b.update("INSERT INTO auth.account(id,username,password_hash) VALUES (?,'legacy','unused')", account);
            b.update(
                    "INSERT INTO catalog.event_occurrence VALUES (?,'Legacy','Hall',clock_timestamp()+interval '1 day','SGD')",
                    event);
            b.update("INSERT INTO catalog.seat VALUES (?,?,'A1',10000)", event, seat);
            b.update(
                    "INSERT INTO booking.hold VALUES (?,?,?,'legacy','seat',clock_timestamp(),clock_timestamp()+interval '5 minutes',NULL)",
                    hold,
                    account,
                    event);
            b.update("INSERT INTO booking.hold_seat VALUES (?,?,?)", hold, event, seat);
            b.update(
                    "INSERT INTO booking.checkout(id,owner_id,hold_id,amount_minor,currency,deadline) SELECT ?,owner_id,id,10000,'SGD',expires_at FROM booking.hold WHERE id=?",
                    checkout,
                    hold);
            b.update("INSERT INTO booking.checkout_seat VALUES (?,?,10000)", checkout, seat);
            b.update(
                    "INSERT INTO booking.payment_attempt(id,checkout_id,status) VALUES (?,?,'SUCCEEDED')",
                    attempt,
                    checkout);
            b.update("UPDATE booking.checkout SET current_attempt_id=? WHERE id=?", attempt, checkout);
            b.update(
                    "INSERT INTO booking.checkout_request VALUES (?,'CHECKOUT','legacy',?,?,?)",
                    account,
                    hold.toString(),
                    checkout,
                    attempt);
            b.update(
                    "INSERT INTO booking.confirmed_booking(id,checkout_id,hold_id,occurrence_id) VALUES (?,?,?,?)",
                    confirmed,
                    checkout,
                    hold,
                    event);
            b.update("INSERT INTO booking.booked_seat VALUES (?,?,?)", confirmed, event, seat);
            b.update(
                    "INSERT INTO booking.seat_inventory(occurrence_id,seat_id,booking_id) VALUES (?,?,?)",
                    event,
                    seat,
                    confirmed);
            String exported =
                    b.queryForObject(
                            "SELECT json_agg(x)::text FROM (SELECT c.id checkout_id,c.amount_minor,c.currency,c.deadline,c.current_attempt_id current_payment_id,a.id payment_id,a.previous_attempt_id,a.status,a.created_at FROM booking.checkout c JOIN booking.payment_attempt a ON a.checkout_id=c.id) x",
                            String.class);
            String sql =
                    Files.readString(
                                    ServiceProcesses.repositoryRoot().resolve("services/payment/ops/import-legacy.sql"))
                            .replace("__LEGACY_JSON__", exported.replace("'", "''"));
            try (var connection = pSource.getConnection();
                    var statement = connection.createStatement()) {
                statement.execute(sql);
            }
            assertThatThrownBy(() -> Flyway.configure().dataSource(bSource).load().migrate())
                    .hasStackTraceContaining("Run the verified payment import");
            assertThat(b.queryForObject("SELECT count(*) FROM booking.payment_attempt", Integer.class)).isEqualTo(1);
            b.execute("CREATE TABLE booking.payment_cutover_verified(payment_id UUID PRIMARY KEY)");
            b.update("INSERT INTO booking.payment_cutover_verified VALUES (?)", attempt);
            Flyway.configure().dataSource(bSource).target("7").load().migrate();
            assertThat(
                            b.queryForObject(
                                    "SELECT count(*) FROM booking.booked_seat WHERE booking_id=?",
                                    Integer.class,
                                    confirmed))
                    .isEqualTo(1);
            Flyway.configure().dataSource(bSource).load().migrate();
            assertThat(
                            b.queryForObject(
                                    "SELECT generation FROM booking.payment_request WHERE id=?", Long.class, attempt))
                    .isZero();
            assertThat(b.queryForObject("SELECT count(*) FROM booking.cancellation", Integer.class)).isZero();
            assertThat(p.queryForObject("SELECT status FROM payment.attempt WHERE id=?", String.class, attempt))
                    .isEqualTo("SUCCEEDED");
            assertThat(
                            p.queryForObject(
                                    "SELECT current_payment_id FROM payment.checkout WHERE checkout_id=?",
                                    UUID.class,
                                    checkout))
                    .isEqualTo(attempt);
            assertThat(
                            b.queryForObject(
                                    "SELECT current_request_id FROM booking.checkout WHERE id=?", UUID.class, checkout))
                    .isEqualTo(attempt);
            assertThat(b.queryForObject("SELECT resolution FROM booking.checkout WHERE id=?", String.class, checkout))
                    .isEqualTo("CONFIRMED");
            assertThat(
                            b.queryForObject(
                                    "SELECT booking_id FROM booking.seat_inventory WHERE seat_id=?", UUID.class, seat))
                    .isEqualTo(confirmed);
            assertThat(b.queryForObject("SELECT count(*) FROM auth.account WHERE id=?", Integer.class, account))
                    .isEqualTo(1);
            assertThat(b.queryForObject("SELECT to_regclass('booking.payment_attempt') IS NULL", Boolean.class))
                    .isTrue();
            assertThat(
                            b.queryForObject(
                                    "SELECT payment_request_id FROM booking.checkout_request WHERE request_key='legacy'",
                                    UUID.class))
                    .isEqualTo(attempt);
            assertThat(
                            b.queryForObject(
                                    "SELECT price_minor FROM booking.checkout_seat WHERE checkout_id=?",
                                    Long.class,
                                    checkout))
                    .isEqualTo(10000);
        }
    }
}
