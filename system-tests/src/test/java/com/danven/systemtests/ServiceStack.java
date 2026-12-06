package com.danven.systemtests;

import com.danven.systemtests.ServiceProcess.Kind;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * The whole system for one scenario: one PostgreSQL container with a database and login per service (no cross-service
 * grants), one plaintext Kafka broker with the production topic layout, and the provider simulator, Inventory,
 * Payment, Reporting and Booking started from their packaged jars. Kafka ACLs stay covered by the Compose ACL smoke.
 * Test SQL arranges data (catalog, accounts, Inventory activation) and reads invariants; it never drives a workflow.
 */
final class ServiceStack implements AutoCloseable {
    static final String OPERATOR_TOKEN = "system-catalog-operator";
    static final String INVENTORY_READ_TOKEN = "system-inventory-read";
    static final String REPORTING_READ_TOKEN = "system-reporting-read";
    static final String PROVIDER_TOKEN = "system-provider-token";
    static final List<String> WORKFLOW_TOPICS =
            List.of(
                    "catalog.publications.v1",
                    "inventory.catalog-results.v1",
                    "inventory.commands.v1",
                    "inventory.results.v1",
                    "payment.commands.v1",
                    "payment.results.v1",
                    "messaging.quarantine.v1");
    static final List<String> FACT_TOPICS = List.of("booking.facts.v1", "payment.facts.v1");

    final Path dir;
    final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");
    final KafkaContainer kafka =
            new KafkaContainer("apache/kafka:4.3.2")
                    .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
                    .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
                    .withEnv("KAFKA_OFFSETS_RETENTION_MINUTES", "43200");
    private final Map<Kind, ServiceProcess> services = new EnumMap<>(Kind.class);
    private final Map<Kind, JdbcTemplate> databases = new EnumMap<>(Kind.class);
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    /**
     * @param dir run folder for service logs and crash markers
     * @param gapGrace {@code messaging.parking.gap-grace} for every workflow consumer
     */
    ServiceStack(Path dir, Duration gapGrace) throws Exception {
        this.dir = dir;
        for (Kind kind : Kind.values()) {
            services.put(kind, new ServiceProcess(kind, dir.resolve("logs")));
        }
        for (Kind kind : List.of(Kind.INVENTORY, Kind.PAYMENT, Kind.REPORTING, Kind.BOOKING)) {
            service(kind)
                    .env("MESSAGING_ENABLED", "true")
                    .env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
                    .arg("messaging.session-timeout-ms", "6000")
                    .arg("messaging.heartbeat-interval-ms", "1000")
                    .arg("messaging.parking.gap-grace", gapGrace.toString())
                    // A7 acknowledges a loss seconds after it parks; deployments keep the 15-minute default.
                    .arg("messaging.lost-sequence.min-gap-age", "PT2S");
        }
    }

    ServiceProcess service(Kind kind) {
        return services.get(kind);
    }

    JdbcTemplate db(Kind kind) {
        return databases.get(kind);
    }

    /** Starts containers, databases, topics and every service, then activates Inventory. */
    ServiceStack start() throws Exception {
        try (var parallel = Executors.newVirtualThreadPerTaskExecutor()) {
            var db = parallel.submit(() -> { postgres.start(); return null; });
            var broker = parallel.submit(() -> { kafka.start(); return null; });
            db.get(3, TimeUnit.MINUTES);
            broker.get(3, TimeUnit.MINUTES);
        }
        createDatabases();
        createTopics();
        configure();
        startAll(List.of(Kind.SIMULATOR, Kind.INVENTORY, Kind.REPORTING));
        db(Kind.INVENTORY).update("UPDATE inventory.authority SET active=TRUE WHERE singleton");
        configureDependents();
        startAll(List.of(Kind.PAYMENT, Kind.BOOKING));
        return this;
    }

    private void createDatabases() {
        var admin =
                new JdbcTemplate(
                        new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        for (Kind kind : Kind.values()) {
            String name = database(kind);
            admin.execute("CREATE ROLE " + name + " LOGIN PASSWORD '" + password(kind) + "'");
            admin.execute("CREATE DATABASE " + name + " OWNER " + name);
            admin.execute("REVOKE ALL ON DATABASE " + name + " FROM PUBLIC");
            // Test-side oracle and arrangement connection; services only ever use their own login.
            databases.put(
                    kind,
                    new JdbcTemplate(
                            new DriverManagerDataSource(url(kind), postgres.getUsername(), postgres.getPassword())));
        }
    }

    private void createTopics() throws Exception {
        var topics = new ArrayList<NewTopic>();
        for (String topic : WORKFLOW_TOPICS) {
            topics.add(new NewTopic(topic, 3, (short) 1).configs(Map.of("retention.ms", "604800000")));
        }
        for (String topic : FACT_TOPICS) {
            topics.add(
                    new NewTopic(topic, 3, (short) 1)
                            .configs(Map.of("cleanup.policy", "delete", "retention.ms", "-1", "retention.bytes", "-1")));
        }
        try (var admin = admin()) {
            admin.createTopics(topics).all().get(30, TimeUnit.SECONDS);
        }
    }

    private void configure() {
        String bootstrap = kafka.getBootstrapServers();
        service(Kind.SIMULATOR)
                .env("SIMULATOR_DB_URL", url(Kind.SIMULATOR))
                .env("SIMULATOR_DB_USER", database(Kind.SIMULATOR))
                .env("SIMULATOR_DB_PASSWORD", password(Kind.SIMULATOR))
                .env("SIMULATOR_TOKEN", PROVIDER_TOKEN)
                .env("SIMULATOR_FAULTS_ENABLED", "true");
        service(Kind.INVENTORY)
                .env("INVENTORY_DB_URL", url(Kind.INVENTORY))
                .env("INVENTORY_DB_USER", database(Kind.INVENTORY))
                .env("INVENTORY_DB_PASSWORD", password(Kind.INVENTORY))
                .env("INVENTORY_READ_TOKEN", INVENTORY_READ_TOKEN)
                .env("KAFKA_BOOTSTRAP", bootstrap);
        service(Kind.REPORTING)
                .env("REPORTING_DB_URL", url(Kind.REPORTING))
                .env("REPORTING_DB_USER", database(Kind.REPORTING))
                .env("REPORTING_DB_PASSWORD", password(Kind.REPORTING))
                .env("REPORTING_READ_TOKEN", REPORTING_READ_TOKEN)
                .env("KAFKA_BOOTSTRAP", bootstrap);
        service(Kind.PAYMENT)
                .env("PAYMENT_DB_URL", url(Kind.PAYMENT))
                .env("PAYMENT_DB_USER", database(Kind.PAYMENT))
                .env("PAYMENT_DB_PASSWORD", password(Kind.PAYMENT))
                .env("PROVIDER_TOKEN", PROVIDER_TOKEN)
                .env("KAFKA_BOOTSTRAP", bootstrap);
        service(Kind.BOOKING)
                .env("SPRING_PROFILES_ACTIVE", "demo")
                .env("DB_URL", url(Kind.BOOKING))
                .env("DB_USER", database(Kind.BOOKING))
                .env("DB_PASSWORD", password(Kind.BOOKING))
                .env("INVENTORY_READ_TOKEN", INVENTORY_READ_TOKEN)
                .env("CATALOG_OPERATOR_TOKEN", OPERATOR_TOKEN)
                .env("KAFKA_BOOTSTRAP", bootstrap);
    }

    /** URLs of services that may have moved port while starting. */
    private void configureDependents() {
        service(Kind.PAYMENT).env("PROVIDER_URL", service(Kind.SIMULATOR).base());
        service(Kind.BOOKING).env("INVENTORY_URL", service(Kind.INVENTORY).base());
    }

    private void startAll(List<Kind> kinds) throws Exception {
        try (var parallel = Executors.newVirtualThreadPerTaskExecutor()) {
            var started = new ArrayList<Future<Object>>();
            for (Kind kind : kinds) {
                started.add(parallel.submit(() -> { service(kind).start(true); return null; }));
            }
            for (var future : started) {
                future.get(3, TimeUnit.MINUTES);
            }
        }
    }

    /**
     * Restarts, disarmed, any service a previous scenario left stopped, so one failure does not cascade through the
     * shared stack.
     */
    void ensureRunning() throws Exception {
        for (Kind kind : Kind.values()) {
            if (!service(kind).alive()) {
                disarmCrash(kind);
                service(kind).start(false);
            }
        }
    }

    /** Stops the service at once, like a killed container. */
    void kill(Kind kind) throws InterruptedException {
        service(kind).stopNow();
    }

    /** Starts the service again on its port, with its current settings. */
    void restart(Kind kind) throws Exception {
        service(kind).stopNow();
        service(kind).start(false);
    }

    /**
     * Arms a crash point for the service's next start; the marker keeps the restart after the crash running.
     *
     * @return the marker file
     */
    Path armCrash(Kind kind, String point, String topic) {
        Path marker = dir.resolve("crash-" + kind.name().toLowerCase() + "-" + point + "-" + UUID.randomUUID());
        service(kind)
                .arg("messaging.crash-point", point)
                .arg("messaging.crash-point-topic", topic)
                .arg("messaging.crash-point-marker", marker.toString());
        return marker;
    }

    void disarmCrash(Kind kind) {
        service(kind)
                .arg("messaging.crash-point", null)
                .arg("messaging.crash-point-topic", null)
                .arg("messaging.crash-point-marker", null);
    }

    /**
     * Seeds an occurrence directly in Booking's catalog tables (the demo has six seats), then publishes it through the
     * operator API and waits until Inventory reports it ready.
     *
     * @param seats seat count; prices vary so amounts are checked per seat
     * @return occurrence ID
     */
    UUID seedOccurrence(int seats) throws Exception {
        UUID occurrence = UUID.randomUUID();
        var booking = db(Kind.BOOKING);
        booking.update(
                "INSERT INTO catalog.event_occurrence(id,title,venue,starts_at,currency) VALUES"
                        + " (?,'System test concert','System test hall',now()+interval '30 days','SGD')",
                occurrence);
        booking.update(
                "INSERT INTO catalog.seat(occurrence_id,id,label,price_minor) SELECT ?,gen_random_uuid(),'S'||n,"
                        + " 5000+100*(n%7) FROM generate_series(1,?) AS n",
                occurrence,
                seats);
        String url = service(Kind.BOOKING).base() + "/internal/v1/catalog/publications/" + occurrence;
        var publish =
                http.send(
                        HttpRequest.newBuilder(URI.create(url))
                                .header("Authorization", "Bearer " + OPERATOR_TOKEN)
                                .POST(HttpRequest.BodyPublishers.noBody())
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
        if (publish.statusCode() / 100 != 2) {
            throw new IllegalStateException("Publication refused: " + publish.statusCode() + " " + publish.body());
        }
        Waits.until(
                Duration.ofSeconds(60),
                "catalog " + occurrence + " ready",
                () -> {
                    var status =
                            http.send(
                                    HttpRequest.newBuilder(URI.create(url))
                                            .header("Authorization", "Bearer " + OPERATOR_TOKEN)
                                            .build(),
                                    HttpResponse.BodyHandlers.ofString());
                    return status.body().contains("\"INVENTORY_READY\"");
                });
        return occurrence;
    }

    /**
     * @param count accounts to create, sharing the demo password
     * @return usernames
     */
    List<String> seedCustomers(int count) {
        var names = new ArrayList<String>();
        for (int i = 0; i < count; i++) {
            String name = "customer_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
            db(Kind.BOOKING)
                    .update(
                            "INSERT INTO auth.account(id,username,password_hash) SELECT gen_random_uuid(),?,password_hash"
                                    + " FROM auth.account WHERE username='alice'",
                            name);
            names.add(name);
        }
        return names;
    }

    Admin admin() {
        return Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
    }

    /**
     * Database and login names as Compose uses them. Booking's login must not be {@code booking}: PostgreSQL's default
     * search path starts with the login's own schema, and Booking owns a {@code booking} schema, so Flyway would look
     * for its history there after the first start.
     */
    private static String database(Kind kind) {
        return switch (kind) {
            case SIMULATOR -> "simulator";
            case BOOKING -> "ticket_booking";
            default -> kind.name().toLowerCase();
        };
    }

    private static String password(Kind kind) {
        return database(kind) + "-system-test-password";
    }

    private String url(Kind kind) {
        return "jdbc:postgresql://" + postgres.getHost() + ":" + postgres.getMappedPort(5432) + "/" + database(kind);
    }

    @Override
    public void close() {
        for (var service : services.values()) {
            try {
                service.stopNow();
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        kafka.stop();
        postgres.stop();
    }
}
