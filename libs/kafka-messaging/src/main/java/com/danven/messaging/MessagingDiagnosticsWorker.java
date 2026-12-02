package com.danven.messaging;

import org.slf4j.*;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Bounded-query transport diagnostics; counts include retained poison records, not just unresolved repairs. Registered
 * by {@link MessagingAutoConfiguration}.
 */
public class MessagingDiagnosticsWorker {
    private static final Logger log = LoggerFactory.getLogger(MessagingDiagnosticsWorker.class);
    private final OutboxStore outbox;

    /**
     * @param outbox service-owned outbox diagnostics
     */
    public MessagingDiagnosticsWorker(OutboxStore outbox) {
        this.outbox = outbox;
    }

    /** Logs backlog and quarantine every thirty seconds; never changes business or transport state. */
    @Scheduled(fixedDelayString = "${messaging.diagnostics-delay-ms:30000}")
    public void report() {
        try {
            var status = outbox.diagnostics();
            log.info(
                    "Messaging backlog pending={} oldestAgeSeconds={} retainedQuarantine={} unresolvedQuarantine={}",
                    status.get("pending_count"),
                    status.get("oldest_age_seconds"),
                    status.get("quarantine_count"),
                    status.get("unresolved_quarantine_count"));
        } catch (RuntimeException failure) {
            log.warn("Messaging diagnostics unavailable error={}", failure.getClass().getSimpleName());
        }
    }
}
