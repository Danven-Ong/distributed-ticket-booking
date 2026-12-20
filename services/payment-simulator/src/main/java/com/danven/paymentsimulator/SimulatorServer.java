package com.danven.paymentsimulator;

import com.sun.net.httpserver.*;

import org.flywaydb.core.Flyway;
import org.springframework.jdbc.core.simple.JdbcClient;

import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import javax.sql.DataSource;

/** Separate HTTP process with an independently owned durable ledger; no real money or card data. */
public final class SimulatorServer implements AutoCloseable {
    private final HttpServer server;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final JdbcClient jdbc;
    private final ObjectMapper json = new ObjectMapper();
    private final String token;
    private final boolean faultsEnabled;
    private final int responseDelayMillis;
    private final AtomicReference<Fault> next = new AtomicReference<>(new Fault("SUCCESS", 0, false, false));

    /**
     * @param source simulator-owned database, never application booking tables
     * @param port listening port, zero for an ephemeral test port
     * @param token shared local service credential
     * @param faultsEnabled enables authenticated operator-only next-submission fault controls
     * @param responseDelayMillis wait before handling each payment request, 0 to 10000, so load tests can imitate a real
     *     provider's response time
     * @throws IOException if binding the HTTP server fails
     */
    public SimulatorServer(
            DataSource source, int port, String token, boolean faultsEnabled, int responseDelayMillis)
            throws IOException {
        if (responseDelayMillis < 0 || responseDelayMillis > 10000) {
            throw new IllegalArgumentException("SIMULATOR_RESPONSE_DELAY_MS must be 0 to 10000");
        }
        this.token = Objects.requireNonNull(token);
        this.faultsEnabled = faultsEnabled;
        this.responseDelayMillis = responseDelayMillis;
        Flyway.configure()
                .dataSource(source)
                .locations("classpath:db/simulator")
                .schemas("simulator")
                .defaultSchema("simulator")
                .load()
                .migrate();
        jdbc = JdbcClient.create(source);
        server = HttpServer.create(new InetSocketAddress(port), 0);
        server.setExecutor(executor);
        server.createContext("/", this::handle);
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            try {
                String path = exchange.getRequestURI().getPath();
                if (path.equals("/health") && exchange.getRequestMethod().equals("GET")) {
                    jdbc.sql("SELECT 1").query(Integer.class).single();
                    respond(exchange, 200, Map.of("status", "UP"));
                    return;
                }
                String authorization = exchange.getRequestHeaders().getFirst("Authorization");
                if (authorization == null
                        || !MessageDigest.isEqual(
                                ("Bearer " + token).getBytes(StandardCharsets.UTF_8),
                                authorization.getBytes(StandardCharsets.UTF_8))) {
                    respond(exchange, 401, Map.of("error", "Unauthorized"));
                    return;
                }
                if (path.equals("/faults/next") && exchange.getRequestMethod().equals("PUT") && faultsEnabled) {
                    var fault = json.readValue(body(exchange), Fault.class);
                    if (!Set.of("SUCCESS", "DECLINE").contains(fault.outcome())
                            || fault.delayMillis() < 0
                            || fault.delayMillis() > 300000) {
                        throw new IllegalArgumentException("Invalid fault");
                    }
                    next.set(fault);
                    respond(exchange, 200, Map.of("configured", true));
                    return;
                }
                String[] segments = path.split("/");
                if (segments.length < 3 || segments.length > 4 || !segments[1].equals("payments")) {
                    respond(exchange, 404, Map.of());
                    return;
                }
                if (responseDelayMillis > 0) {
                    Thread.sleep(responseDelayMillis);
                }
                UUID id = UUID.fromString(segments[2]);
                boolean refund = segments.length == 4 && segments[3].equals("refund");
                if (segments.length == 4 && !refund) {
                    respond(exchange, 404, Map.of());
                    return;
                }
                String method = exchange.getRequestMethod();
                boolean lose = false;
                if (method.equals("PUT") && !refund) {
                    var input = json.readValue(body(exchange), Submission.class);
                    if (input.amountMinor() < 0 || !"SGD".equals(input.currency()) || input.deadline() == null) {
                        throw new IllegalArgumentException("Invalid purchase");
                    }
                    Instant deadline =
                            Instant.parse(input.deadline()).truncatedTo(java.time.temporal.ChronoUnit.MICROS);
                    // Synchronize fault consumption only. Database uniqueness owns payment correctness across
                    // processes.
                    synchronized (next) {
                        if (lookup(id).isEmpty()) {
                            var fault = next.getAndSet(new Fault("SUCCESS", 0, false, false));
                            int inserted =
                                    jdbc.sql(
                                                    """
                                    INSERT INTO simulator.payment(id,amount_minor,currency,deadline,status,complete_at,lose_response,lose_refund_response)
                                    VALUES (:id,:amount,:currency,:deadline,
                                      CASE WHEN :decline OR :deadline<=clock_timestamp() THEN 'DECLINED' ELSE 'PENDING' END,
                                      clock_timestamp()+make_interval(secs => :delay),:lost,:refundLost)
                                    ON CONFLICT DO NOTHING
                                    """)
                                            .param("id", id)
                                            .param("amount", input.amountMinor())
                                            .param("currency", input.currency())
                                            .param("deadline", deadline.atOffset(ZoneOffset.UTC))
                                            .param("decline", fault.outcome().equals("DECLINE"))
                                            .param("delay", fault.delayMillis() / 1000.0)
                                            .param("lost", fault.loseResponse())
                                            .param("refundLost", fault.loseRefundResponse())
                                            .update();
                            lose = inserted == 1 && fault.loseResponse();
                        }
                    }
                    var existing = lookup(id).orElseThrow();
                    lose = existing.loseResponse(); // Suppress automatic HTTP transport retries too; GET still
                    // discovers the result.
                    if (existing.amountMinor() != input.amountMinor()
                            || !existing.currency().equals(input.currency())
                            || !existing.deadline().equals(deadline)) {
                        respond(exchange, 409, Map.of("error", "Payment ID binding mismatch"));
                        return;
                    }
                } else if (!method.equals("GET") || refund) {
                    if (!(method.equals("PUT") && refund)) {
                        respond(exchange, 405, Map.of());
                        return;
                    }
                }
                if (lookup(id).isEmpty()) {
                    respond(exchange, 404, Map.of());
                    return;
                }
                jdbc.sql(
                                "UPDATE simulator.payment SET status='SUCCEEDED' WHERE id=:id AND status='PENDING' AND complete_at<=clock_timestamp()")
                        .param("id", id)
                        .update();
                if (refund) {
                    var changed =
                            jdbc.sql(
                                            "UPDATE simulator.payment SET status='REFUNDED' WHERE id=:id AND status='SUCCEEDED' RETURNING lose_refund_response")
                                    .param("id", id)
                                    .query(Boolean.class)
                                    .optional();
                    lose = changed.orElse(false) || lookup(id).orElseThrow().loseRefundResponse();
                    if (!lookup(id).orElseThrow().status().equals("REFUNDED")) {
                        respond(exchange, 409, Map.of());
                        return;
                    }
                }
                if (lose) {
                    return;
                } // Ledger committed; deliberately close without an HTTP response.
                var payment = lookup(id).orElseThrow();
                respond(
                        exchange,
                        200,
                        Map.of(
                                "id",
                                id,
                                "amountMinor",
                                payment.amountMinor(),
                                "currency",
                                payment.currency(),
                                "status",
                                payment.status()));
            } catch (IllegalArgumentException e) {
                respond(exchange, 400, Map.of("error", "Invalid simulator request"));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt(); // Shutting down; the caller sees a lost response.
            } catch (RuntimeException e) {
                respond(exchange, 503, Map.of("error", "Simulator unavailable"));
            }
        }
    }

    private Optional<Payment> lookup(UUID id) {
        return jdbc.sql(
                        "SELECT amount_minor,currency,deadline,status,lose_response,lose_refund_response FROM simulator.payment WHERE id=:id")
                .param("id", id)
                .query(
                        (r, n) ->
                                new Payment(
                                        r.getLong(1),
                                        r.getString(2),
                                        r.getObject(3, OffsetDateTime.class).toInstant(),
                                        r.getString(4),
                                        r.getBoolean(5),
                                        r.getBoolean(6)))
                .optional();
    }

    private String body(HttpExchange exchange) throws IOException {
        byte[] bytes = exchange.getRequestBody().readNBytes(4097);
        if (bytes.length > 4096) {
            throw new IllegalArgumentException("Body too large");
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private void respond(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = json.writeValueAsBytes(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    @Override
    public void close() {
        server.stop(0);
        executor.close();
    }

    public record Fault(String outcome, long delayMillis, boolean loseResponse, boolean loseRefundResponse) {}

    record Submission(long amountMinor, String currency, String deadline) {}

    record Payment(
            long amountMinor,
            String currency,
            Instant deadline,
            String status,
            boolean loseResponse,
            boolean loseRefundResponse) {}
}
