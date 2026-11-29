package com.danven.ticketbooking;

import org.apache.kafka.clients.admin.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.*;
import java.util.concurrent.TimeUnit;

/** Independent Inventory processes and credentials; test SQL is used only to arrange faults or inspect invariants. */
final class InventoryFixture implements AutoCloseable {
    final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.3.2");
    final PostgreSQLContainer database =
            new PostgreSQLContainer("postgres:18.6-alpine")
                    .withUsername("inventory")
                    .withPassword("inventory-fixture-password");
    Process first, second;
    int port, otherPort;
    JdbcTemplate sql;

    void start(DynamicPropertyRegistry p) throws Exception {
        kafka.start();
        database.start();
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            admin.createTopics(
                            List.of(
                                            "catalog.publications.v1",
                                            "inventory.catalog-results.v1",
                                            "inventory.commands.v1",
                                            "inventory.results.v1",
                                            "payment.commands.v1",
                                            "payment.results.v1",
                                            "booking.facts.v1",
                                            "payment.facts.v1",
                                            "messaging.quarantine.v1")
                                    .stream()
                                    .map(t -> new NewTopic(t, 3, (short) 1))
                                    .toList())
                    .all()
                    .get(20, TimeUnit.SECONDS);
        }
        sql =
                new JdbcTemplate(
                        new DriverManagerDataSource(
                                database.getJdbcUrl(), database.getUsername(), database.getPassword()));
        port = ServiceProcesses.port();
        otherPort = ServiceProcesses.port();
        first = launch(port);
        second = launch(otherPort);
        sql.update("UPDATE inventory.authority SET active=TRUE WHERE singleton");
        p.add("messaging.enabled", () -> "true");
        p.add("messaging.security-protocol", () -> "PLAINTEXT");
        p.add("messaging.bootstrap", kafka::getBootstrapServers);
        p.add("inventory.url", () -> "http://localhost:" + port);
        p.add("inventory.read-token", () -> "read-fixture-token");
    }

    Process launch(int target) throws Exception {
        return ServiceProcesses.start(
                "inventory",
                target,
                Map.of(
                        "INVENTORY_DB_URL",
                        database.getJdbcUrl(),
                        "INVENTORY_DB_USER",
                        database.getUsername(),
                        "INVENTORY_DB_PASSWORD",
                        database.getPassword(),
                        "INVENTORY_READ_TOKEN",
                        "read-fixture-token",
                        "MESSAGING_ENABLED",
                        "true",
                        "KAFKA_BOOTSTRAP",
                        kafka.getBootstrapServers(),
                        "KAFKA_SECURITY_PROTOCOL",
                        "PLAINTEXT"),
                "/actuator/health/readiness",
                "--messaging.session-timeout-ms=6000",
                "--messaging.heartbeat-interval-ms=1000");
    }

    @Override
    public void close() {
        ServiceProcesses.stop(first);
        ServiceProcesses.stop(second);
        database.stop();
        kafka.stop();
    }
}
