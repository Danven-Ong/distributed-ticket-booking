package com.danven.payment;

import static org.assertj.core.api.Assertions.*;

import com.danven.messaging.telemetry.MessageTracing;
import com.danven.payment.integrations.provider.ProviderClient;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

/**
 * Several workers against a real database and a scripted provider: nobody is charged twice, nobody waits for a slow
 * payment that is not theirs, and no more payments than workers are ever in progress. Kafka is off; results stay in
 * the outbox, where they are counted.
 */
@SpringBootTest(properties = {"payment.worker.enabled=false", "messaging.enabled=false"})
class PaymentRecoveryWorkerIT {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18.6-alpine");
    static final Provider provider;

    static {
        postgres.start();
        try {
            provider = new Provider();
        } catch (IOException failure) {
            throw new IllegalStateException(failure);
        }
    }

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
        registry.add("payment.provider-url", () -> "http://localhost:" + provider.server.getAddress().getPort());
    }

    @Autowired PaymentService payments;
    @Autowired ProviderClient client;
    @Autowired MessageTracing tracing;
    @Autowired TransactionTemplate tx;
    @Autowired JdbcTemplate db;
    PaymentRecoveryWorker worker;

    @BeforeEach
    void reset() {
        provider.reset();
    }

    @AfterEach
    void stop() {
        if (worker != null) {
            worker.stop();
        }
    }

    @AfterAll
    static void close() {
        provider.server.stop(0);
        provider.threads.close();
    }

    @Test
    void oneWorkerSettlesWaitingPaymentsBackToBack() throws Exception {
        var ids = pending(10);
        long started = System.nanoTime();
        start(1, 1000);
        awaitStatus(ids, "SUCCEEDED", Duration.ofSeconds(20));
        // Resting after each payment would take at least nine seconds.
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(4));
    }

    @Test
    void fiveWorkersChargeEachPaymentOnceAndNeverExceedFiveAtATime() throws Exception {
        provider.delayMillis = 40;
        var ids = pending(40);
        start(5, 50);
        awaitStatus(ids, "SUCCEEDED", Duration.ofSeconds(30));
        assertThat(provider.mostAtOnce.get()).isBetween(2, 5);
        for (UUID id : ids) {
            assertThat(provider.submissions(id)).as("charge requests for %s", id).isEqualTo(1);
            assertSettledOnce(id);
        }
    }

    @Test
    void aSlowPaymentDoesNotHoldUpTheOthers() throws Exception {
        UUID slow = pending(1).getFirst();
        provider.slow.put(slow, 1500);
        start(2, 50);
        await(Duration.ofSeconds(5), () -> provider.reads(slow) == 1);
        var others = pending(10);
        awaitStatus(others, "SUCCEEDED", Duration.ofSeconds(10));
        assertThat(status(slow)).as("still waiting for the provider").isEqualTo("PENDING");
        awaitStatus(List.of(slow), "SUCCEEDED", Duration.ofSeconds(10));
    }

    @Test
    void anExpiredLeaseStillChargesOnceAndReportsOnce() throws Exception {
        UUID id = pending(1).getFirst();
        // Both workers must have been told "unknown payment" before either may submit it.
        provider.bothRead.put(id, new CountDownLatch(2));
        start(2, 50);
        await(Duration.ofSeconds(5), () -> provider.reads(id) == 1);
        db.update("UPDATE payment.attempt SET next_poll_at=clock_timestamp() WHERE id=?", id);
        await(Duration.ofSeconds(5), () -> provider.submissions(id) == 2);
        awaitStatus(List.of(id), "SUCCEEDED", Duration.ofSeconds(10));
        worker.stop(); // waits for the second worker's late answer to be applied
        assertSettledOnce(id);
    }

    @Test
    void refundsAndDeclinesKeepTheirMeaning() throws Exception {
        var ids = pending(6);
        var declined = ids.subList(0, 2);
        var bought = ids.subList(2, 6);
        declined.forEach(id -> provider.outcome.put(id, "DECLINED"));
        start(5, 50);
        awaitStatus(declined, "DECLINED", Duration.ofSeconds(10));
        awaitStatus(bought, "SUCCEEDED", Duration.ofSeconds(10));
        for (UUID id : bought) {
            UUID checkout = db.queryForObject("SELECT checkout_id FROM payment.attempt WHERE id=?", UUID.class, id);
            tx.executeWithoutResult(t -> payments.decideRefund("booking", id, checkout, UUID.randomUUID().toString()));
        }
        awaitStatus(bought, "REFUNDED", Duration.ofSeconds(10));
        bought.forEach(id -> assertThat(provider.refunds(id)).as("refunds of %s", id).isEqualTo(1));
        assertThat(declined).allSatisfy(id -> assertThat(status(id)).isEqualTo("DECLINED"));
    }

    @Test
    void anUnavailableProviderIsRetriedLaterNotInALoop() throws Exception {
        UUID id = pending(1).getFirst();
        provider.unavailable.add(id);
        start(5, 20);
        await(Duration.ofSeconds(5), () -> provider.reads(id) == 1);
        Thread.sleep(700); // the first retry is due a second after the failure
        assertThat(provider.reads(id)).isEqualTo(1);
        assertThat(status(id)).isEqualTo("PENDING");
        provider.unavailable.clear();
        awaitStatus(List.of(id), "SUCCEEDED", Duration.ofSeconds(10));
        assertSettledOnce(id);
    }

    @Test
    void stoppingSavesOpenCallsAndTakesNoMore() throws Exception {
        provider.delayMillis = 400;
        var ids = pending(6);
        start(2, 50);
        await(Duration.ofSeconds(5), () -> provider.atOnce.get() == 2);
        worker.stop();
        var after = ids.stream().map(this::status).toList();
        assertThat(after).containsOnly("SUCCEEDED", "PENDING");
        assertThat(Collections.frequency(after, "SUCCEEDED")).isEqualTo(2);
        int requests = provider.requests.get();
        Thread.sleep(300);
        assertThat(provider.requests.get()).isEqualTo(requests);
        db.update("UPDATE payment.attempt SET next_poll_at='infinity' WHERE status='PENDING'");
    }

    private void start(int workers, long pollDelayMs) {
        worker = new PaymentRecoveryWorker(payments, client, tracing, workers, pollDelayMs);
        worker.start();
    }

    private List<UUID> pending(int count) {
        return IntStream.range(0, count)
                .mapToObj(n -> tx.execute(t -> {
                    var terms = new PaymentService.AttemptInput(12000, "SGD", Instant.now().plusSeconds(300), null);
                    var decision = payments.decidePayment("booking", UUID.randomUUID(), UUID.randomUUID().toString(), terms);
                    return ((PaymentService.Accepted) decision).payment().paymentId();
                }))
                .toList();
    }

    private String status(UUID id) {
        return db.queryForObject("SELECT status FROM payment.attempt WHERE id=?", String.class, id);
    }

    /** One charge at the provider, one version change, and one result for Booking. */
    private void assertSettledOnce(UUID id) {
        assertThat(provider.charges(id)).as("charges for %s", id).isEqualTo(1);
        assertThat(db.queryForObject("SELECT version FROM payment.attempt WHERE id=?", Long.class, id)).isEqualTo(1);
        assertThat(db.queryForObject(
                        "SELECT count(*) FROM messaging.outbox WHERE topic='payment.results.v1' AND body::text LIKE ?",
                        Long.class,
                        "%" + id + "%"))
                .as("results for %s", id)
                .isEqualTo(1);
    }

    private void awaitStatus(List<UUID> ids, String wanted, Duration timeout) throws Exception {
        await(timeout, () -> ids.stream().allMatch(id -> status(id).equals(wanted)));
    }

    private static void await(Duration timeout, Callable<Boolean> condition) throws Exception {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.call()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("Not reached within " + timeout);
            }
            Thread.sleep(10);
        }
    }

    /** Idempotent by payment ID like the real simulator, with scripted delays, outcomes and failures. */
    static final class Provider {
        private static final ObjectMapper JSON = new ObjectMapper();
        final HttpServer server = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        final ExecutorService threads = Executors.newVirtualThreadPerTaskExecutor();
        final Map<UUID, String> ledger = new ConcurrentHashMap<>();
        final Map<String, AtomicInteger> counts = new ConcurrentHashMap<>();
        final Map<UUID, Integer> slow = new ConcurrentHashMap<>();
        final Map<UUID, String> outcome = new ConcurrentHashMap<>();
        final Map<UUID, CountDownLatch> bothRead = new ConcurrentHashMap<>();
        final Set<UUID> unavailable = ConcurrentHashMap.newKeySet();
        final AtomicInteger atOnce = new AtomicInteger();
        final AtomicInteger mostAtOnce = new AtomicInteger();
        final AtomicInteger requests = new AtomicInteger();
        volatile int delayMillis;

        Provider() throws IOException {
            server.setExecutor(threads);
            server.createContext("/payments/", this::handle);
            server.start();
        }

        void reset() {
            List.of(ledger, counts, slow, outcome, bothRead).forEach(Map::clear);
            unavailable.clear();
            List.of(mostAtOnce, requests).forEach(n -> n.set(0));
            delayMillis = 0;
        }

        int reads(UUID id) {
            return count("read", id).get();
        }

        int submissions(UUID id) {
            return count("submit", id).get();
        }

        int charges(UUID id) {
            return count("charge", id).get();
        }

        int refunds(UUID id) {
            return count("refund", id).get();
        }

        private AtomicInteger count(String what, UUID id) {
            return counts.computeIfAbsent(what + id, key -> new AtomicInteger());
        }

        private void handle(HttpExchange exchange) throws IOException {
            requests.incrementAndGet();
            mostAtOnce.accumulateAndGet(atOnce.incrementAndGet(), Math::max);
            try (exchange) {
                String[] path = exchange.getRequestURI().getPath().split("/");
                UUID id = UUID.fromString(path[2]);
                boolean read = exchange.getRequestMethod().equals("GET");
                boolean refund = path.length == 4;
                exchange.getRequestBody().readAllBytes();
                count(read ? "read" : refund ? "refund-request" : "submit", id).incrementAndGet();
                Thread.sleep(slow.getOrDefault(id, delayMillis));
                if (unavailable.contains(id)) {
                    answer(exchange, 503, Map.of());
                    return;
                }
                if (!read && refund) {
                    if (ledger.replace(id, "SUCCEEDED", "REFUNDED")) {
                        count("refund", id).incrementAndGet();
                    }
                } else if (!read && ledger.putIfAbsent(id, outcome.getOrDefault(id, "SUCCEEDED")) == null) {
                    count("charge", id).incrementAndGet();
                }
                String status = ledger.get(id);
                var gate = bothRead.get(id);
                if (read && gate != null) {
                    gate.countDown();
                    gate.await(1500, TimeUnit.MILLISECONDS);
                }
                answer(
                        exchange,
                        status == null ? 404 : 200,
                        status == null
                                ? Map.of()
                                : Map.of("id", id, "amountMinor", 12000, "currency", "SGD", "status", status));
            } catch (InterruptedException stopping) {
                Thread.currentThread().interrupt();
            } finally {
                atOnce.decrementAndGet();
            }
        }

        private static void answer(HttpExchange exchange, int status, Map<String, ?> body) throws IOException {
            byte[] bytes = JSON.writeValueAsBytes(body);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
        }
    }
}
