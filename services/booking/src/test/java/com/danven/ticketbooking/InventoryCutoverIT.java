package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.*;
import tools.jackson.databind.node.*;

import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** Executes the shipped offline planner, import/fence/activation scripts and retained-data forward migrations. */
class InventoryCutoverIT {
    @TempDir Path files;
    final ObjectMapper json = new ObjectMapper();

    @Test
    void quiescedCutoverPreservesIdsHistoricalPricesResaleAndActiveDeadlines() throws Exception {
        try (var source = new PostgreSQLContainer("postgres:18.6-alpine");
                var target = new PostgreSQLContainer("postgres:18.6-alpine")) {
            source.start();
            target.start();
            var sourceData =
                    new DriverManagerDataSource(source.getJdbcUrl(), source.getUsername(), source.getPassword());
            var targetData =
                    new DriverManagerDataSource(target.getJdbcUrl(), target.getUsername(), target.getPassword());
            var b = new JdbcTemplate(sourceData);
            var i = new JdbcTemplate(targetData);
            Flyway.configure().dataSource(sourceData).target("9").load().migrate();
            Flyway.configure()
                    .dataSource(targetData)
                    .locations(
                            "filesystem:"
                                    + ServiceProcesses.repositoryRoot()
                                            .resolve("services/inventory/src/main/resources/db/migration"))
                    .defaultSchema("public")
                    .load()
                    .migrate();
            UUID owner = UUID.randomUUID(),
                    event = UUID.randomUUID(),
                    seat = UUID.randomUUID(),
                    otherSeat = UUID.randomUUID();
            b.update("INSERT INTO auth.account(id,username,password_hash) VALUES (?,'cutover','unused')", owner);
            b.update(
                    "INSERT INTO catalog.event_occurrence VALUES (?,'Cutover','Hall','2030-01-01T00:00:00Z','SGD')",
                    event);
            b.update(
                    "INSERT INTO catalog.seat VALUES (?,?,'A1',12000),(?,?,'A2',11000)", event, seat, event, otherSeat);
            UUID emptyOccurrence = UUID.randomUUID();
            b.update(
                    "INSERT INTO catalog.event_occurrence VALUES (?,'Empty retained layout','Hall','2030-01-01T00:00:00Z','SGD')",
                    emptyOccurrence);
            UUID oldHold = seedHold(b, owner, event, seat, "old", true),
                    newHold = seedHold(b, owner, event, seat, "new", true),
                    active = seedHold(b, owner, event, otherSeat, "active", false);
            UUID oldBooking = UUID.randomUUID(), newBooking = UUID.randomUUID();
            var financial = json.createObjectNode();
            financial.put("schemaVersion", 1).put("kind", "payment");
            var financialTables = financial.putObject("tables");
            financialTables.putArray("payment.checkout");
            financialTables.putArray("payment.attempt");
            financialTables.putArray("payment.command");
            financialTables.putArray("payment.refund");
            seedPurchase(b, financialTables, owner, event, seat, oldHold, oldBooking, 10000, true);
            seedPurchase(b, financialTables, owner, event, seat, newHold, newBooking, 12000, false);
            b.update(
                    "INSERT INTO booking.seat_inventory(occurrence_id,seat_id,booking_id) VALUES (?,?,?)",
                    event,
                    seat,
                    newBooking);
            b.update(
                    "INSERT INTO booking.seat_inventory(occurrence_id,seat_id,hold_id) VALUES (?,?,?)",
                    event,
                    otherSeat,
                    active);
            b.update(
                    "INSERT INTO booking.cancellation_request VALUES (?,'retained-cancellation-key',?)",
                    owner,
                    oldBooking);
            String deadline =
                    b.queryForObject("SELECT expires_at::text FROM booking.hold WHERE id=?", String.class, active);
            assertThatThrownBy(() -> Flyway.configure().dataSource(sourceData).load().migrate())
                    .hasMessageContaining("verified Inventory import");
            var manifest = json.createObjectNode();
            manifest.put("schemaVersion", 1).put("kind", "booking");
            var tables = manifest.putObject("tables");
            new org.springframework.transaction.support.TransactionTemplate(
                            new org.springframework.jdbc.datasource.DataSourceTransactionManager(sourceData))
                    .executeWithoutResult(
                            status -> {
                                b.execute("SET LOCAL TIME ZONE 'UTC'");
                                for (String table :
                                        List.of(
                                                "catalog.event_occurrence",
                                                "catalog.seat",
                                                "catalog.publication",
                                                "booking.hold",
                                                "booking.hold_seat",
                                                "booking.seat_inventory",
                                                "booking.checkout",
                                                "booking.checkout_seat",
                                                "booking.checkout_request",
                                                "booking.payment_request",
                                                "booking.confirmed_booking",
                                                "booking.booked_seat",
                                                "booking.cancellation",
                                                "booking.cancellation_request")) {
                                    tables.set(
                                            table,
                                            json.readTree(
                                                    b.queryForObject(
                                                            "SELECT COALESCE(jsonb_agg(to_jsonb(r)),'[]'::jsonb)::text FROM "
                                                                    + table
                                                                    + " r",
                                                            String.class)));
                                }
                            });
            Files.writeString(files.resolve("booking.json"), json.writeValueAsString(manifest));
            Files.writeString(files.resolve("payment.json"), json.writeValueAsString(financial));
            Path plan = files.resolve("plan.json");
            run(
                    true,
                    "node",
                    ServiceProcesses.repositoryRoot().resolve("scripts/m4-cutover/prepare-inventory.cjs").toString(),
                    files.toString(),
                    plan.toString());
            // Canonicalization must match the application's actual Jackson wire records, including integer money.
            var prepared = json.readTree(Files.readString(plan));
            var catalog = prepared.path("catalogs").get(0);
            var record =
                    json.readValue(
                            catalog.path("snapshot").asText(),
                            com.danven.ticketbooking.messaging.MessageContracts.Catalog.class);
            assertThat(json.writeValueAsString(record)).isEqualTo(catalog.path("snapshot").asText());
            cutover(true, "Import", source, target, plan);
            assertThat(i.queryForObject("SELECT active FROM inventory.authority", Boolean.class)).isFalse();
            b.update("UPDATE catalog.event_occurrence SET title='Unexpected write' WHERE id=?", event);
            cutover(false, "VerifySource", source, target, plan);
            b.update("UPDATE catalog.event_occurrence SET title='Cutover' WHERE id=?", event);
            cutover(true, "VerifySource", source, target, plan);
            assertThatThrownBy(
                            () -> b.update("UPDATE booking.hold SET released_at=clock_timestamp() WHERE id=?", active))
                    .hasMessageContaining("cutover in progress");
            cutover(false, "Activate", source, target, plan);
            Flyway.configure().dataSource(sourceData).load().migrate();
            cutover(true, "Activate", source, target, plan);
            assertThat(i.queryForObject("SELECT active FROM inventory.authority", Boolean.class)).isTrue();
            assertThat(i.queryForObject("SELECT expires_at::text FROM inventory.hold WHERE id=?", String.class, active))
                    .isEqualTo(deadline);
            assertThat(
                            i.queryForObject(
                                    "SELECT booking_id FROM inventory.allocation WHERE seat_id=?", UUID.class, seat))
                    .isEqualTo(newBooking);
            assertThat(
                            i.queryForObject(
                                    "SELECT count(*) FROM inventory.purchase_seat WHERE seat_id=?",
                                    Integer.class,
                                    seat))
                    .isEqualTo(2);
            assertThat(
                            i.queryForObject(
                                    "SELECT price_minor FROM inventory.hold_seat WHERE hold_id=?", Long.class, oldHold))
                    .isEqualTo(10000);
            assertThat(b.queryForObject("SELECT idempotency_key FROM booking.hold WHERE id=?", String.class, oldHold))
                    .isEqualTo("old");
            assertThat(
                            b.queryForObject(
                                    "SELECT count(*) FROM booking.cancellation_request WHERE request_key='retained-cancellation-key'",
                                    Integer.class))
                    .isEqualTo(1);
            assertThatThrownBy(() -> b.update("UPDATE booking.legacy_seat_inventory SET hold_id=NULL"))
                    .hasMessageContaining("Allocation authority moved");
            int port = ServiceProcesses.port();
            var process =
                    ServiceProcesses.start(
                            "inventory",
                            port,
                            Map.of(
                                    "INVENTORY_DB_URL",
                                    target.getJdbcUrl(),
                                    "INVENTORY_DB_USER",
                                    target.getUsername(),
                                    "INVENTORY_DB_PASSWORD",
                                    target.getPassword(),
                                    "INVENTORY_READ_TOKEN",
                                    "retained-read-token"),
                            "/actuator/health/readiness");
            try (var http = HttpClient.newHttpClient()) {
                var response =
                        http.send(
                                HttpRequest.newBuilder(
                                                URI.create(
                                                        "http://localhost:"
                                                                + port
                                                                + "/internal/v1/holds/"
                                                                + oldHold
                                                                + "?owner="
                                                                + owner))
                                        .header("Authorization", "Bearer retained-read-token")
                                        .GET()
                                        .build(),
                                HttpResponse.BodyHandlers.ofString());
                assertThat(response.statusCode()).isEqualTo(200);
                assertThat(json.readTree(response.body()).path("status").asText()).isEqualTo("CANCELLED");
                var empty =
                        http.send(
                                HttpRequest.newBuilder(
                                                URI.create(
                                                        "http://localhost:"
                                                                + port
                                                                + "/internal/v1/events/"
                                                                + emptyOccurrence
                                                                + "/availability"))
                                        .header("Authorization", "Bearer retained-read-token")
                                        .GET()
                                        .build(),
                                HttpResponse.BodyHandlers.ofString());
                assertThat(empty.statusCode()).isEqualTo(200);
                assertThat(json.readTree(empty.body()).path("seats").size()).isZero();
            } finally {
                ServiceProcesses.stop(process);
            }
        }
    }

    @Test
    void plannerRefusesUnknownFinancialWorkWithoutWritingAPlan() throws Exception {
        Files.copy(
                ServiceProcesses.repositoryRoot().resolve("services/booking/src/test/resources/migration/booking.json"),
                files.resolve("booking.json"));
        Files.copy(
                ServiceProcesses.repositoryRoot().resolve("services/booking/src/test/resources/migration/payment.json"),
                files.resolve("payment.json"));
        run(
                false,
                "node",
                ServiceProcesses.repositoryRoot().resolve("scripts/m4-cutover/prepare-inventory.cjs").toString(),
                files.toString(),
                files.resolve("plan.json").toString());
        assertThat(files.resolve("plan.json")).doesNotExist();
    }

    @Test
    void plannerPreservesBigintMoneyAndCanonicalMicroseconds() throws Exception {
        var source = json.createObjectNode();
        source.put("schemaVersion", 1).put("kind", "booking");
        var tables = source.putObject("tables");
        for (String name :
                List.of(
                        "catalog.event_occurrence",
                        "catalog.seat",
                        "booking.hold",
                        "booking.hold_seat",
                        "booking.seat_inventory",
                        "booking.checkout",
                        "booking.checkout_seat",
                        "booking.checkout_request",
                        "booking.payment_request",
                        "booking.confirmed_booking",
                        "booking.booked_seat",
                        "booking.cancellation",
                        "booking.cancellation_request")) {
            tables.putArray(name);
        }
        UUID event = UUID.randomUUID(), seat = UUID.randomUUID();
        ((ArrayNode) tables.path("catalog.event_occurrence"))
                .addObject()
                .put("id", event.toString())
                .put("title", "Exact money")
                .put("venue", "Hall")
                .put("currency", "SGD")
                .put("starts_at", "2030-01-01T00:00:00.123450Z");
        ((ArrayNode) tables.path("catalog.seat"))
                .addObject()
                .put("id", seat.toString())
                .put("occurrence_id", event.toString())
                .put("label", "A1")
                .put("price_minor", Long.MAX_VALUE);
        var payment = json.createObjectNode();
        payment.put("schemaVersion", 1).put("kind", "payment");
        var financial = payment.putObject("tables");
        for (String name : List.of("payment.checkout", "payment.attempt", "payment.command", "payment.refund")) {
            financial.putArray(name);
        }
        Files.writeString(files.resolve("booking.json"), json.writeValueAsString(source));
        Files.writeString(files.resolve("payment.json"), json.writeValueAsString(payment));
        Path plan = files.resolve("plan.json");
        run(
                true,
                "node",
                ServiceProcesses.repositoryRoot().resolve("scripts/m4-cutover/prepare-inventory.cjs").toString(),
                files.toString(),
                plan.toString());
        var snapshot = json.readTree(Files.readString(plan)).path("catalogs").get(0).path("snapshot").asText();
        assertThat(json.readTree(snapshot).path("seats").get(0).path("priceMinor").asLong()).isEqualTo(Long.MAX_VALUE);
        assertThat(
                        json.writeValueAsString(
                                json.readValue(
                                        snapshot, com.danven.ticketbooking.messaging.MessageContracts.Catalog.class)))
                .isEqualTo(snapshot);
    }

    UUID seedHold(JdbcTemplate b, UUID owner, UUID event, UUID seat, String key, boolean historical) {
        UUID id = UUID.randomUUID();
        b.update(
                "INSERT INTO booking.hold(id,owner_id,occurrence_id,idempotency_key,request_seats,created_at,expires_at) VALUES (?,?,?,?,?,clock_timestamp()-interval '1 minute',clock_timestamp()+interval '4 minutes')",
                id,
                owner,
                event,
                key,
                seat.toString());
        b.update("INSERT INTO booking.hold_seat VALUES (?,?,?)", id, event, seat);
        return id;
    }

    void seedPurchase(
            JdbcTemplate b,
            ObjectNode financial,
            UUID owner,
            UUID event,
            UUID seat,
            UUID hold,
            UUID booking,
            long amount,
            boolean cancelled) {
        UUID checkout = UUID.randomUUID(), request = UUID.randomUUID(), payment = UUID.randomUUID();
        b.update(
                "INSERT INTO booking.checkout(id,owner_id,hold_id,amount_minor,currency,deadline,resolution) SELECT ?,owner_id,id,?,'SGD',expires_at,? FROM booking.hold WHERE id=?",
                checkout,
                amount,
                cancelled ? "CANCELLED" : "CONFIRMED",
                hold);
        b.update("INSERT INTO booking.checkout_seat VALUES (?,?,?)", checkout, seat, amount);
        b.update(
                "INSERT INTO booking.payment_request(id,checkout_id,payment_id,phase,observed_status) VALUES (?,?,?,'DONE',?)",
                request,
                checkout,
                payment,
                cancelled ? "REFUNDED" : "SUCCEEDED");
        b.update("UPDATE booking.checkout SET current_request_id=? WHERE id=?", request, checkout);
        b.update(
                "INSERT INTO booking.confirmed_booking(id,checkout_id,hold_id,occurrence_id) VALUES (?,?,?,?)",
                booking,
                checkout,
                hold,
                event);
        b.update("INSERT INTO booking.booked_seat VALUES (?,?,?)", booking, event, seat);
        if (cancelled) {
            b.update("INSERT INTO booking.cancellation VALUES (?,?,clock_timestamp())", UUID.randomUUID(), booking);
        }
        var terms = ((ArrayNode) financial.path("payment.checkout")).addObject();
        terms.put("client_id", "booking")
                .put("checkout_id", checkout.toString())
                .put("amount_minor", amount)
                .put("currency", "SGD")
                .put(
                        "hold_deadline",
                        b.queryForObject(
                                        "SELECT deadline FROM booking.checkout WHERE id=?",
                                        java.time.OffsetDateTime.class,
                                        checkout)
                                .toInstant()
                                .toString());
        ((ArrayNode) financial.path("payment.attempt"))
                .addObject()
                .put("client_id", "booking")
                .put("checkout_id", checkout.toString())
                .put("id", payment.toString())
                .put("status", cancelled ? "REFUNDED" : "SUCCEEDED");
    }

    void cutover(boolean success, String mode, PostgreSQLContainer source, PostgreSQLContainer target, Path plan)
            throws Exception {
        run(
                success,
                "pwsh",
                "-NoProfile",
                "-File",
                ServiceProcesses.repositoryRoot().resolve("scripts/m4-cutover/inventory-cutover.ps1").toString(),
                "-Mode",
                mode,
                "-InventoryContainer",
                target.getContainerId(),
                "-InventoryDatabase",
                target.getDatabaseName(),
                "-InventoryUser",
                target.getUsername(),
                "-BookingContainer",
                source.getContainerId(),
                "-BookingDatabase",
                source.getDatabaseName(),
                "-BookingUser",
                source.getUsername(),
                "-PlanFile",
                plan.toString(),
                "-Quiesced");
    }

    void run(boolean success, String... command) throws Exception {
        Path log = files.resolve("command-" + UUID.randomUUID() + ".log");
        var process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(log.toFile()).start();
        assertThat(process.waitFor(45, TimeUnit.SECONDS)).isTrue();
        if (success) {
            assertThat(process.exitValue()).withFailMessage(Files.readString(log)).isZero();
        } else {
            assertThat(process.exitValue()).withFailMessage(Files.readString(log)).isNotZero();
        }
    }
}
