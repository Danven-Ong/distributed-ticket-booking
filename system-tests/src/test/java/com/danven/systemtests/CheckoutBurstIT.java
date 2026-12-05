package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.*;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * A4 then A6 on one fresh stack.
 *
 * <p>A4: 120 checkouts over about 20 seconds, distinct seats, 1-2 seats each, 20 cancelled after confirmation; 3
 * checkouts already in Payment's provider reconciliation (the simulator keeps them pending 20 s) before the burst.
 * Targets: all 120 terminal within 120 s of the last submission, the 3 complete during the burst, no duplicates;
 * recorded: publication rate per service, peak backlog size and age, drain time, p50/p95.
 *
 * <p>A6: Reporting's per-occurrence counts and amounts equal Booking's and Payment's authoritative queries, before and
 * after an offline rebuild done as {@code reporting-rebuild.ps1} does it (stop, reset the group to earliest, run
 * {@code services/reporting/ops/rebuild.sql}, restart, wait for FRESH).
 */
@Tag("acceptance")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class CheckoutBurstIT {
    static final int BURST = 120, CANCELLED = 20, PRE_ADMITTED = 3;
    static final Duration WINDOW = Duration.ofSeconds(20);
    static final String REPORTING_GROUP = "reporting-projections-v1";
    static final List<String> FACTS = List.of("booking.facts.v1", "payment.facts.v1");
    ServiceStack stack;
    UUID occurrence;

    @BeforeAll
    void start() throws Exception {
        SharedStack.release();
        stack = new ServiceStack(SystemPaths.run("acceptance", "a4-a6-burst"), Duration.ofSeconds(30)).start();
    }

    @AfterAll
    void stop() {
        if (stack != null) {
            stack.close();
        }
    }

    @Test
    @Order(1)
    void finiteBurstOfOneHundredTwentyCheckouts() throws Exception {
        occurrence = stack.seedOccurrence(BURST * 2 + PRE_ADMITTED * 2);
        var names = stack.seedCustomers(BURST + PRE_ADMITTED);
        var customers = new ArrayList<CustomerClient>();
        for (String name : names) {
            customers.add(new CustomerClient(stack.service(Kind.BOOKING).base()).login(name));
        }
        var seats = Journeys.seats(customers.getFirst(), occurrence);

        // Three checkouts the provider keeps pending for 20 s: Payment is still reconciling them when the burst starts.
        var simulator = stack.db(Kind.SIMULATOR);
        var preAdmitted = new ArrayList<UUID>();
        int cursor = 0;
        for (int i = 0; i < PRE_ADMITTED; i++) {
            var customer = customers.get(BURST + i);
            UUID hold = Journeys.id(Journeys.acceptedHold(customer, occurrence, seats.subList(cursor, cursor + 2), Duration.ofSeconds(30)));
            cursor += 2;
            long before = simulator.queryForObject("SELECT count(*) FROM simulator.payment", Long.class);
            delayNextPayment();
            preAdmitted.add(Journeys.id(customer.checkout(hold, Journeys.key())));
            Waits.until(
                    Duration.ofSeconds(30),
                    "provider received pre-admitted checkout " + i,
                    () -> simulator.queryForObject("SELECT count(*) FROM simulator.payment", Long.class) > before);
        }
        for (int i = 0; i < PRE_ADMITTED; i++) {
            assertThat(customers.get(BURST + i).checkout(preAdmitted.get(i)).get("status").asString())
                    .as("in payment reconciliation before the burst")
                    .isEqualTo("PAYMENT_PENDING");
        }

        var groups = new ArrayList<List<UUID>>();
        for (int i = 0; i < BURST; i++) {
            int size = 1 + i % 2;
            groups.add(seats.subList(cursor, cursor + size));
            cursor += size;
        }
        var cancel = new HashSet<Integer>();
        for (int i = 0; i < CANCELLED; i++) {
            cancel.add(i * (BURST / CANCELLED) + 3);
        }

        try (var recorder = new AcceptanceRecorder(stack).start()) {
            var preDone = new java.util.concurrent.ConcurrentHashMap<UUID, Instant>();
            var watcher = Thread.ofVirtual().start(() -> {
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(180);
                while (preDone.size() < PRE_ADMITTED && System.nanoTime() < deadline) {
                    for (int i = 0; i < PRE_ADMITTED; i++) {
                        UUID id = preAdmitted.get(i);
                        if (preDone.containsKey(id)) {
                            continue;
                        }
                        try {
                            String status = customers.get(BURST + i).checkout(id).get("status").asString();
                            if (!Journeys.PENDING.contains(status)) {
                                preDone.put(id, Instant.now());
                            }
                        } catch (Exception retry) {
                            // polled again next round
                        }
                    }
                    try {
                        Thread.sleep(250);
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            });
            recorder.mark("burst-start");
            var outcomes = BurstDriver.run(occurrence, customers.subList(0, BURST), groups, WINDOW, cancel, Duration.ofSeconds(160));
            recorder.mark("burst-end");
            Instant lastSubmission = outcomes.stream().map(BurstDriver.Outcome::submitted).max(Instant::compareTo).orElseThrow();
            Instant burstStart = recorder.marked("burst-start");
            Instant drained = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (drained == null && System.nanoTime() < deadline) {
                Thread.sleep(1000);
                drained = recorder.drainedAfter(recorder.marked("burst-end"));
            }
            watcher.join(Duration.ofSeconds(30));

            var oracle = new DatabaseOracle(stack);
            long terminalInTime =
                    outcomes.stream()
                            .filter(o -> o.terminal() != null && !o.terminal().isAfter(lastSubmission.plusSeconds(120)))
                            .count();
            Instant lastTerminal = outcomes.stream().map(BurstDriver.Outcome::terminal).filter(t -> t != null).max(Instant::compareTo).orElse(null);
            var results = new LinkedHashMap<String, Object>();
            results.put("submissions", outcomes.size());
            results.put("submissionWindowMs", Duration.between(burstStart, lastSubmission).toMillis());
            results.put("confirmed", outcomes.stream().filter(o -> "CONFIRMED".equals(o.status())).count());
            results.put("cancelledAndRefunded", outcomes.stream().filter(o -> o.cancellation() != null).count());
            results.put("terminalWithin120sOfLastSubmission", terminalInTime);
            results.put("lastTerminalAfterLastSubmissionMs", lastTerminal == null ? null : Duration.between(lastSubmission, lastTerminal).toMillis());
            results.put("preAdmittedCompletedAfterBurstStartMs", preAdmitted.stream()
                    .map(id -> preDone.containsKey(id) ? Duration.between(burstStart, preDone.get(id)).toMillis() : null)
                    .toList());
            results.put("drainedAfterBurstEndMs", drained == null ? null : Duration.between(recorder.marked("burst-end"), drained).toMillis());
            results.put("p50Ms", BurstDriver.percentile(outcomes, 50));
            results.put("p95Ms", BurstDriver.percentile(outcomes, 95));
            results.put("peaks", recorder.peaks());
            results.put("publicationRateDuringBurst", recorder.publicationRates(burstStart, lastTerminal == null ? Instant.now() : lastTerminal));
            results.put("errors", outcomes.stream().filter(o -> o.error() != null).map(o -> o.index() + ": " + o.error()).toList());
            results.put("duplicates", oracle.duplicates());
            var report = recorder.write("a4-burst", results);
            AcceptanceLog.line("A4", results.entrySet().stream()
                    .filter(e -> !e.getKey().equals("errors") || !((List<?>) e.getValue()).isEmpty())
                    .map(e -> e.getKey() + "=" + e.getValue()).toList() + " report " + report);

            assertThat(outcomes).allSatisfy(o -> assertThat(o.error()).isNull());
            assertThat(terminalInTime).as("terminal within 120 s of the last submission").isEqualTo(BURST);
            assertThat(outcomes.stream().filter(o -> o.cancellation() != null).count()).isEqualTo(CANCELLED);
            assertThat(preDone).as("pre-admitted checkouts completed").hasSize(PRE_ADMITTED);
            assertThat(preDone.values()).as("pre-admitted checkouts completed during the burst")
                    .allMatch(t -> t.isAfter(burstStart) && !t.isAfter(lastTerminal));
            for (int i = 0; i < PRE_ADMITTED; i++) {
                assertThat(customers.get(BURST + i).checkout(preAdmitted.get(i)).get("status").asString()).isEqualTo("CONFIRMED");
            }
            assertThat(oracle.duplicates()).isEmpty();
            assertThat(drained).as("outboxes and lag drained after the burst").isNotNull();
        }
    }

    @Test
    @Order(2)
    void reportingReconcilesBeforeAndAfterOfflineRebuild() throws Exception {
        assertThat(occurrence).as("A4 ran first").isNotNull();
        var oracle = new DatabaseOracle(stack);
        var expected = oracle.totals(occurrence);
        var reporting = new ReportingClient(stack.service(Kind.REPORTING).base());
        Duration live =
                Waits.timed(Duration.ofSeconds(60), "Reporting reconciles after A4", () -> reporting.totals(occurrence).equals(expected));
        assertThat(expected.confirmedBookings()).as("confirmed, net of cancellations").isEqualTo(BURST + PRE_ADMITTED - CANCELLED);
        assertThat(expected.cancelledBookings()).isEqualTo(CANCELLED);

        // Offline rebuild, in reporting-rebuild.ps1's order: stop, reset to earliest, empty projections, restart.
        stack.kill(Kind.REPORTING);
        var kafka = new KafkaControl(stack.kafka);
        kafka.awaitNoMembers(REPORTING_GROUP);
        var earliest = new HashMap<TopicPartition, OffsetAndMetadata>();
        for (String topic : FACTS) {
            for (int p = 0; p < 3; p++) {
                earliest.put(new TopicPartition(topic, p), new OffsetAndMetadata(kafka.logStart(topic, p)));
            }
        }
        try (var admin = kafka.admin()) {
            admin.alterConsumerGroupOffsets(REPORTING_GROUP, earliest).all().get(15, TimeUnit.SECONDS);
        }
        for (String topic : FACTS) {
            var committed = kafka.committed(REPORTING_GROUP, topic);
            for (int p = 0; p < 3; p++) {
                assertThat(committed.get(p)).as(topic + "-" + p + " at earliest").isEqualTo(kafka.logStart(topic, p));
            }
        }
        stack.db(Kind.REPORTING).execute(Files.readString(SystemPaths.root().resolve("services/reporting/ops/rebuild.sql")));
        stack.service(Kind.REPORTING).start(false);
        Instant restarted = Instant.now();
        Duration fresh =
                Waits.timed(Duration.ofSeconds(120), "Reporting FRESH after rebuild", () -> "FRESH".equals(reporting.freshness(occurrence)));
        assertThat(reporting.totals(occurrence)).as("equal after rebuild").isEqualTo(oracle.totals(occurrence));
        AcceptanceLog.line("A6", "occurrence " + occurrence + " " + expected + " equal in Reporting " + live.toMillis()
                + " ms after A4; offline rebuild from earliest reached FRESH " + fresh.toMillis()
                + " ms after restart at " + restarted + " and still equal");
    }

    private void delayNextPayment() throws Exception {
        var response = HttpClient.newHttpClient()
                .send(
                        HttpRequest.newBuilder(URI.create(stack.service(Kind.SIMULATOR).base() + "/faults/next"))
                                .header("Authorization", "Bearer " + ServiceStack.PROVIDER_TOKEN)
                                .header("Content-Type", "application/json")
                                .PUT(HttpRequest.BodyPublishers.ofString(
                                        "{\"outcome\":\"SUCCESS\",\"delayMillis\":20000,\"loseResponse\":false,\"loseRefundResponse\":false}"))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
    }
}
