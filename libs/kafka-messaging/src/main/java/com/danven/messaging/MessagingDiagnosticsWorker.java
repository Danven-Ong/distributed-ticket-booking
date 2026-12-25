package com.danven.messaging;

import com.danven.messaging.config.MessagingAutoConfiguration;
import com.danven.messaging.telemetry.MessageTracing;
import org.slf4j.*;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Bounded-query transport diagnostics; counts include retained poison records, not just unresolved repairs. Registered
 * by {@link MessagingAutoConfiguration}.
 */
public class MessagingDiagnosticsWorker {
    private static final Logger log = LoggerFactory.getLogger(MessagingDiagnosticsWorker.class);
    private final OutboxStore outbox;
    private final StreamParkingService parking;
    private final LostSequenceService lostSequences;
    private final MessageTracing tracing;

    /**
     * @param outbox service-owned outbox diagnostics
     * @param parking parked-stream counts
     * @param lostSequences acknowledged-loss counts
     */
    public MessagingDiagnosticsWorker(
            OutboxStore outbox, StreamParkingService parking, LostSequenceService lostSequences) {
        this(outbox, parking, lostSequences, MessageTracing.noop());
    }

    /**
     * @param outbox service-owned outbox diagnostics
     * @param parking parked-stream counts
     * @param lostSequences acknowledged-loss counts
     * @param tracing a report that finds unfinished transport work, or fails, is traced
     */
    public MessagingDiagnosticsWorker(
            OutboxStore outbox, StreamParkingService parking, LostSequenceService lostSequences, MessageTracing tracing) {
        this.outbox = outbox;
        this.parking = parking;
        this.lostSequences = lostSequences;
        this.tracing = tracing;
    }

    /** Logs backlog, quarantine, parking and acknowledged losses every thirty seconds; never changes business or transport state. */
    @Scheduled(fixedDelayString = "${messaging.diagnostics-delay-ms:30000}")
    public void report() {
        try (var run = tracing.workerRun("MessagingDiagnosticsWorker")) {
            report(run);
        }
    }

    private void report(MessageTracing.WorkerRun run) {
        try {
            var status = outbox.diagnostics();
            var parked = parking.diagnostics();
            var lost = lostSequences.diagnostics();
            if (positive(status.get("pending_count"))
                    || positive(status.get("unresolved_quarantine_count"))
                    || positive(parked.get("parked_streams"))
                    || positive(lost.get("lost_requests_pending"))) {
                run.begin();
            }
            log.info(
                    "Messaging backlog pending={} oldestAgeSeconds={} retainedQuarantine={} unresolvedQuarantine={}"
                            + " parkedStreams={} parkedMessages={} oldestParkedAgeSeconds={} acknowledgedLost={}"
                            + " lostRequestsPending={}",
                    status.get("pending_count"),
                    status.get("oldest_age_seconds"),
                    status.get("quarantine_count"),
                    status.get("unresolved_quarantine_count"),
                    parked.getOrDefault("parked_streams", 0),
                    parked.getOrDefault("parked_messages", 0),
                    parked.getOrDefault("oldest_parked_age_seconds", 0),
                    lost.getOrDefault("acknowledged_lost", 0),
                    lost.getOrDefault("lost_requests_pending", 0));
        } catch (RuntimeException failure) {
            run.failed(failure);
            log.warn("Messaging diagnostics unavailable error={}", failure.getClass().getSimpleName());
        }
    }

    private static boolean positive(Object count) {
        return count instanceof Number n && n.longValue() > 0;
    }
}
