package com.danven.systemtests;

import com.danven.systemtests.ServiceProcess.Kind;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Samples the stack every second while a timed scenario runs: per producing service the unpublished outbox size and
 * oldest age and the published count (for publication rates), and per consumer group its lag. A sample that cannot be
 * read (Kafka paused, a service's database busy) is recorded as missing, never guessed.
 */
final class AcceptanceRecorder implements AutoCloseable {
    static final List<Kind> PRODUCERS = List.of(Kind.BOOKING, Kind.INVENTORY, Kind.PAYMENT);
    static final Map<String, List<String>> GROUPS =
            Map.of(
                    "booking-catalog-v1", List.of("inventory.catalog-results.v1", "inventory.results.v1"),
                    "booking-payments-v1", List.of("payment.results.v1"),
                    "inventory-catalog-v1", List.of("catalog.publications.v1", "inventory.commands.v1"),
                    "payment-workflows-v1", List.of("payment.commands.v1"),
                    "reporting-projections-v1", List.of("booking.facts.v1", "payment.facts.v1"));

    /** One second's observation. Null values were unreadable at that moment. */
    record Sample(
            Instant at,
            Map<String, Long> backlog,
            Map<String, Double> oldestSeconds,
            Map<String, Long> published,
            Map<String, Long> lag) {
        long totalBacklog() {
            return backlog.values().stream().mapToLong(v -> v == null ? Long.MAX_VALUE / 8 : v).sum();
        }

        boolean drained() {
            return backlog.values().stream().allMatch(v -> v != null && v == 0)
                    && lag.values().stream().allMatch(v -> v != null && v == 0);
        }
    }

    private final ServiceStack stack;
    private final DatabaseOracle oracle;
    private final KafkaControl kafka;
    private final List<Sample> samples = new ArrayList<>();
    private final Map<String, Instant> marks = new LinkedHashMap<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();

    AcceptanceRecorder(ServiceStack stack) {
        this.stack = stack;
        this.oracle = new DatabaseOracle(stack);
        this.kafka = new KafkaControl(stack.kafka);
    }

    AcceptanceRecorder start() {
        timer.scheduleAtFixedRate(this::sample, 0, 1, TimeUnit.SECONDS);
        return this;
    }

    /** Names a moment (pause, unpause, last submission) for the report. */
    synchronized void mark(String name) {
        marks.put(name, Instant.now());
    }

    synchronized Instant marked(String name) {
        return marks.get(name);
    }

    synchronized List<Sample> samples() {
        return List.copyOf(samples);
    }

    private void sample() {
        var backlog = new LinkedHashMap<String, Long>();
        var oldest = new LinkedHashMap<String, Double>();
        var published = new LinkedHashMap<String, Long>();
        for (Kind kind : PRODUCERS) {
            String name = kind.name().toLowerCase();
            try {
                var b = oracle.backlog(kind);
                backlog.put(name, b.size());
                oldest.put(name, b.oldestSeconds());
                published.put(name, oracle.published(kind));
            } catch (RuntimeException unreadable) {
                backlog.put(name, null);
                oldest.put(name, null);
                published.put(name, null);
            }
        }
        var lag = new LinkedHashMap<String, Long>();
        for (var group : GROUPS.entrySet()) {
            try {
                lag.put(group.getKey(), kafka.lag(group.getKey(), group.getValue()));
            } catch (Exception unreadable) {
                lag.put(group.getKey(), null);
            }
        }
        synchronized (this) {
            samples.add(new Sample(Instant.now(), backlog, oldest, published, lag));
        }
    }

    /** @return the first moment at or after {@code from} when every outbox and every group's lag was zero */
    Instant drainedAfter(Instant from) {
        return samples().stream()
                .filter(s -> !s.at().isBefore(from) && s.drained())
                .map(Sample::at)
                .findFirst()
                .orElse(null);
    }

    /** @return the largest backlog of one service, and the oldest unpublished age it reached */
    Map<String, String> peaks() {
        var peaks = new LinkedHashMap<String, String>();
        for (Kind kind : PRODUCERS) {
            String name = kind.name().toLowerCase();
            long size = 0;
            double age = 0;
            for (var s : samples()) {
                Long b = s.backlog().get(name);
                Double a = s.oldestSeconds().get(name);
                size = Math.max(size, b == null ? 0 : b);
                age = Math.max(age, a == null ? 0 : a);
            }
            peaks.put(name, "peak backlog " + size + ", oldest " + String.format("%.1f", age) + " s");
        }
        return peaks;
    }

    /** @return records published per second by each service between two moments */
    Map<String, String> publicationRates(Instant from, Instant to) {
        var rates = new LinkedHashMap<String, String>();
        var window = samples().stream().filter(s -> !s.at().isBefore(from) && !s.at().isAfter(to)).toList();
        if (window.size() < 2) {
            return rates;
        }
        var first = window.getFirst();
        var last = window.getLast();
        double seconds = Duration.between(first.at(), last.at()).toMillis() / 1000.0;
        for (Kind kind : PRODUCERS) {
            String name = kind.name().toLowerCase();
            Long a = first.published().get(name), b = last.published().get(name);
            rates.put(name, a == null || b == null ? "n/a" : String.format("%.1f/s", (b - a) / seconds));
        }
        return rates;
    }

    /** Writes every sample and mark as JSON into the run folder. */
    Path write(String scenario, Map<String, Object> results) throws Exception {
        var report = new LinkedHashMap<String, Object>();
        report.put("scenario", scenario);
        report.put("environment", Environment.describe());
        report.put("marks", marks);
        report.put("results", results);
        report.put("samples", samples());
        Path file = stack.dir.resolve(scenario + "-report.json");
        Files.writeString(file, CustomerClient.JSON.writerWithDefaultPrettyPrinter().writeValueAsString(report));
        return file;
    }

    @Override
    public void close() {
        timer.shutdownNow();
    }
}
