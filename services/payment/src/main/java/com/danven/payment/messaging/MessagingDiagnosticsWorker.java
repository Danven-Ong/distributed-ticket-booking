package com.danven.payment.messaging;

import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Bounded-query transport diagnostics; counts include retained poison records, not just unresolved repairs. */
@Component
@ConditionalOnProperty(name = "payment.messaging.enabled", havingValue = "true")
public class MessagingDiagnosticsWorker {
    private static final Logger log = LoggerFactory.getLogger(MessagingDiagnosticsWorker.class);
    private final MessagingRepository repository;

    /**
     * @param repository service-owned messaging diagnostics
     */
    public MessagingDiagnosticsWorker(MessagingRepository repository) {
        this.repository = repository;
    }

    /** Logs backlog and quarantine every thirty seconds; never changes business or transport state. */
    @Scheduled(fixedDelayString = "${payment.messaging.diagnostics-delay-ms:30000}")
    public void report() {
        try {
            var status = repository.diagnostics();
            log.info(
                    "Messaging backlog pending={} oldestAgeSeconds={} retainedQuarantine={}",
                    status.get("pending_count"),
                    status.get("oldest_age_seconds"),
                    status.get("quarantine_count"));
        } catch (RuntimeException failure) {
            log.warn("Messaging diagnostics unavailable error={}", failure.getClass().getSimpleName());
        }
    }
}
