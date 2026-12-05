package com.danven.systemtests;

import static org.assertj.core.api.Assertions.*;

import com.danven.systemtests.ServiceProcess.Kind;

import org.junit.jupiter.api.*;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * A2: the broker is frozen ({@code docker pause}) for 60 seconds under a trickle of one checkout per second, started 10
 * seconds before and stopped 10 seconds after. Targets: the customer API stays up and admits holds as pending; after
 * unpause every outbox and every group's lag reach zero within 30 seconds; every admitted checkout is terminal within
 * 120 seconds of unpause; no duplicates. Inventory refuses a hold command older than 28 s, so holds requested early in
 * the pause are decided {@code COMMAND_TOO_OLD} after it: a correct decision, recorded, never a stale hold.
 */
@Tag("acceptance")
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class KafkaPauseIT {
    static final Duration BEFORE = Duration.ofSeconds(10), PAUSE = Duration.ofSeconds(60), AFTER = Duration.ofSeconds(10);
    ServiceStack stack;

    @BeforeAll
    void start() throws Exception {
        SharedStack.release();
        stack = new ServiceStack(SystemPaths.run("acceptance", "a2-kafka-pause"), Duration.ofSeconds(30)).start();
    }

    @AfterAll
    void stop() {
        if (stack != null) {
            stack.close();
        }
    }

    @Test
    void brokerPausedSixtySecondsUnderTrickle() throws Exception {
        int count = (int) (BEFORE.plus(PAUSE).plus(AFTER).toSeconds());
        UUID occurrence = stack.seedOccurrence(count * 2);
        var customers = new ArrayList<CustomerClient>();
        for (String name : stack.seedCustomers(count)) {
            customers.add(new CustomerClient(stack.service(Kind.BOOKING).base()).login(name));
        }
        var seats = Journeys.seats(customers.getFirst(), occurrence);
        var groups = new ArrayList<List<UUID>>();
        for (int i = 0; i < count; i++) {
            groups.add(seats.subList(2 * i, 2 * i + 2));
        }
        var kafka = new KafkaControl(stack.kafka);
        try (var recorder = new AcceptanceRecorder(stack).start();
                var control = Executors.newSingleThreadScheduledExecutor()) {
            recorder.mark("trickle-start");
            control.schedule(() -> { kafka.pause(); recorder.mark("pause"); }, BEFORE.toMillis(), TimeUnit.MILLISECONDS);
            control.schedule(
                    () -> { kafka.unpause(); recorder.mark("unpause"); },
                    BEFORE.plus(PAUSE).toMillis(),
                    TimeUnit.MILLISECONDS);
            var outcomes =
                    BurstDriver.run(
                            occurrence,
                            customers,
                            groups,
                            Duration.ofSeconds(count - 1),
                            Set.of(),
                            PAUSE.plusSeconds(150));
            recorder.mark("trickle-end");
            Instant unpause = recorder.marked("unpause");
            Instant drained = null;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            while (drained == null && System.nanoTime() < deadline) {
                Thread.sleep(1000);
                drained = recorder.drainedAfter(recorder.marked("trickle-end"));
            }
            var oracle = new DatabaseOracle(stack);
            var results = new LinkedHashMap<String, Object>();
            long admitted = outcomes.stream().filter(o -> o.checkout() != null).count();
            long terminalInTime =
                    outcomes.stream()
                            .filter(o -> o.checkout() != null && o.terminal() != null
                                    && !o.terminal().isAfter(unpause.plusSeconds(120)))
                            .count();
            Instant lastTerminal =
                    outcomes.stream().filter(o -> o.checkout() != null).map(BurstDriver.Outcome::terminal).filter(t -> t != null).max(Instant::compareTo).orElse(null);
            var rejected = outcomes.stream().filter(o -> o.holdRejection() != null).toList();
            results.put("holdsRequested", outcomes.size());
            results.put("holdsRejected", rejected.size() + " " + rejected.stream().map(BurstDriver.Outcome::holdRejection).distinct().toList());
            results.put("admitted", admitted);
            results.put("confirmed", outcomes.stream().filter(o -> "CONFIRMED".equals(o.status())).count());
            results.put("checkoutsTerminalWithin120sOfUnpause", terminalInTime);
            results.put("lastTerminalAfterUnpauseMs", lastTerminal == null ? null : Duration.between(unpause, lastTerminal).toMillis());
            results.put("drainedAfterTrickleEndMs", drained == null ? null : Duration.between(recorder.marked("trickle-end"), drained).toMillis());
            results.put("drainedAfterUnpauseMs", drained == null ? null : Duration.between(unpause, drained).toMillis());
            results.put("peaks", recorder.peaks());
            results.put("publicationAfterUnpause", recorder.publicationRates(unpause, unpause.plusSeconds(30)));
            results.put("p50Ms", BurstDriver.percentile(outcomes, 50));
            results.put("p95Ms", BurstDriver.percentile(outcomes, 95));
            results.put("errors", outcomes.stream().filter(o -> o.error() != null).map(o -> o.index() + ": " + o.error()).toList());
            results.put("duplicates", oracle.duplicates());
            var report = recorder.write("a2-kafka-pause", results);
            AcceptanceLog.line("A2", results.entrySet().stream()
                    .filter(e -> !e.getKey().equals("errors") || !((List<?>) e.getValue()).isEmpty())
                    .map(e -> e.getKey() + "=" + e.getValue()).toList() + " report " + report);

            assertThat(outcomes).as("every request reached a decision").allSatisfy(o -> assertThat(o.error()).isNull());
            assertThat(rejected).as("rejections are expired requests made during the pause").allSatisfy(o -> {
                assertThat(o.holdRejection()).isEqualTo("COMMAND_TOO_OLD");
                assertThat(o.submitted()).isAfterOrEqualTo(recorder.marked("pause").minusSeconds(2)).isBefore(unpause);
            });
            assertThat(admitted).as("checkouts admitted").isPositive();
            assertThat(terminalInTime).as("terminal within 120 s of unpause").isEqualTo(admitted);
            assertThat(oracle.duplicates()).isEmpty();
            assertThat(drained).as("outboxes and lag drained").isNotNull();
            assertThat(Duration.between(unpause, drained)).as("drained within 30 s of unpause (trickle ran 10 s past it)")
                    .isLessThanOrEqualTo(Duration.ofSeconds(30));
        }
    }
}
