package com.danven.ticketbooking.booking;

import static org.assertj.core.api.Assertions.*;

import com.danven.ticketbooking.messaging.CheckoutFactContracts;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.util.*;

/** V12 on a populated V11 database stages one CheckoutFact per checkout, identical to the live mapping. */
class CheckoutFactMigrationIT {
    static final List<String> TABLES =
            List.of(
                    "booking.checkout ORDER BY id",
                    "booking.confirmed_booking ORDER BY id",
                    "booking.cancellation ORDER BY id",
                    "messaging.outbox WHERE stream_type<>'checkout-facts' ORDER BY id");

    @Test
    void v12BackfillsEveryCheckoutWithTheLiveMapping() throws Exception {
        try (var postgres = new PostgreSQLContainer("postgres:18.6-alpine")) {
            postgres.start();
            var source =
                    new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
            var db = new JdbcTemplate(source);
            Flyway.configure().dataSource(source).target("11").load().migrate();

            UUID account = UUID.randomUUID(), event = UUID.randomUUID();
            db.update("INSERT INTO auth.account(id,username,password_hash) VALUES (?,'legacy','unused')", account);
            db.update(
                    "INSERT INTO catalog.event_occurrence VALUES (?,'Legacy','Hall',clock_timestamp()+interval '1 day','SGD')",
                    event);
            var open = checkout(db, account, event, 1, "OPEN");
            var confirmed = checkout(db, account, event, 2, "CONFIRMED");
            var cancelled = checkout(db, account, event, 1, "CANCELLED");
            var refundRequired = checkout(db, account, event, 1, "REFUND_REQUIRED");
            UUID confirmedBooking = book(db, confirmed, event);
            UUID cancelledBooking = book(db, cancelled, event);
            db.update(
                    "INSERT INTO booking.cancellation VALUES (?,?,clock_timestamp())", UUID.randomUUID(), cancelledBooking);
            var before = snapshot(db);

            assertThat(Flyway.configure().dataSource(source).target("12").load().migrate().targetSchemaVersion)
                    .isEqualTo("12");
            assertThat(snapshot(db)).as("existing rows and other streams unchanged").isEqualTo(before);

            var json = new ObjectMapper();
            var live = new CheckoutRepository(JdbcClient.create(source));
            var rows =
                    db.queryForList(
                            "SELECT aggregate_id,sequence,topic,body FROM messaging.outbox WHERE stream_type='checkout-facts'");
            assertThat(rows).hasSize(4);
            var facts = new HashMap<UUID, CheckoutFactContracts.CheckoutFact>();
            for (var row : rows) {
                var m = json.readValue((String) row.get("body"), CheckoutFactContracts.Message.class);
                assertThat(row.get("sequence")).isEqualTo(1L);
                assertThat(row.get("topic")).isEqualTo(CheckoutFactContracts.TOPIC);
                assertThat(m.sequence()).isEqualTo(1);
                assertThat(m.aggregateId())
                        .isEqualTo(row.get("aggregate_id"))
                        .isEqualTo(m.payload().checkoutId())
                        .isEqualTo(m.correlationId());
                assertThat(m.messageId()).isEqualTo(m.operationId()).isEqualTo(m.causationId());
                assertThat(List.of(m.type(), m.producer(), m.aggregateType()))
                        .containsExactly("CheckoutFact", "booking", "checkout");
                assertThat(m.payload()).isEqualTo(live.fact(m.aggregateId()));
                facts.put(m.aggregateId(), m.payload());
            }
            assertThat(facts.get(open).resolution()).isEqualTo("OPEN");
            assertThat(facts.get(open).bookingId()).isNull();
            assertThat(facts.get(confirmed).seatCount()).isEqualTo(2);
            assertThat(facts.get(confirmed).bookingId()).isEqualTo(confirmedBooking);
            assertThat(facts.get(confirmed).confirmedAt()).isNotNull();
            assertThat(facts.get(confirmed).cancelledAt()).isNull();
            assertThat(facts.get(cancelled).bookingId()).isEqualTo(cancelledBooking);
            assertThat(facts.get(cancelled).cancelledAt()).isNotNull();
            assertThat(facts.get(refundRequired).bookingId()).isNull();
            assertThat(
                            db.queryForList(
                                    "SELECT sequence FROM messaging.outgoing_sequence WHERE stream_type='checkout-facts'",
                                    Long.class))
                    .as("live staging continues each stream at version 2")
                    .hasSize(4)
                    .containsOnly(1L);
        }
    }

    /** Inserts a V11 checkout with its hold and priced seats; amounts are 10000 cents per seat. */
    private static UUID checkout(JdbcTemplate db, UUID account, UUID event, int seats, String resolution) {
        UUID hold = UUID.randomUUID(), checkout = UUID.randomUUID();
        db.update(
                "INSERT INTO booking.hold(id,owner_id,occurrence_id,idempotency_key,request_seats,created_at,expires_at)"
                        + " VALUES (?,?,?,?,'seats',clock_timestamp(),clock_timestamp()+interval '5 minutes')",
                hold,
                account,
                event,
                "legacy-" + checkout);
        db.update(
                "INSERT INTO booking.checkout(id,owner_id,hold_id,amount_minor,currency,deadline,resolution)"
                        + " SELECT ?,owner_id,id,?,'SGD',expires_at,? FROM booking.hold WHERE id=?",
                checkout,
                10000L * seats,
                resolution,
                hold);
        for (int i = 0; i < seats; i++) {
            UUID seat = UUID.randomUUID();
            db.update("INSERT INTO catalog.seat VALUES (?,?,?,10000)", event, seat, "S" + seat.toString().substring(0, 8));
            db.update("INSERT INTO booking.hold_seat VALUES (?,?,?)", hold, event, seat);
            db.update("INSERT INTO booking.checkout_seat VALUES (?,?,10000)", checkout, seat);
        }
        return checkout;
    }

    private static UUID book(JdbcTemplate db, UUID checkout, UUID event) {
        UUID booking = UUID.randomUUID();
        db.update(
                "INSERT INTO booking.confirmed_booking(id,checkout_id,hold_id,occurrence_id)"
                        + " SELECT ?,id,hold_id,? FROM booking.checkout WHERE id=?",
                booking,
                event,
                checkout);
        db.update(
                "INSERT INTO booking.booked_seat SELECT ?,occurrence_id,seat_id FROM booking.hold_seat h"
                        + " JOIN booking.checkout c ON c.hold_id=h.hold_id WHERE c.id=?",
                booking,
                checkout);
        return booking;
    }

    private static Map<String, List<Map<String, Object>>> snapshot(JdbcTemplate db) {
        var tables = new LinkedHashMap<String, List<Map<String, Object>>>();
        for (String table : TABLES) {
            tables.put(table, db.queryForList("SELECT * FROM " + table));
        }
        return tables;
    }
}
