package com.danven.messaging;

import com.danven.messaging.config.MessagingAutoConfiguration;
import com.danven.messaging.telemetry.MessageTracing;
import org.slf4j.*;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Scheduled messaging retention on the isolated maintenance scheduler, never on business or relay threads. Registered
 * by {@link MessagingAutoConfiguration} unless {@code messaging.cleanup.enabled=false}.
 */
public class MessagingCleanupWorker {
    private static final Logger log = LoggerFactory.getLogger(MessagingCleanupWorker.class);
    private final MessagingCleanupService cleanup;
    private final MessageTracing tracing;

    /**
     * @param cleanup bounded retention batches
     */
    public MessagingCleanupWorker(MessagingCleanupService cleanup) {
        this(cleanup, MessageTracing.noop());
    }

    /**
     * @param cleanup bounded retention batches
     * @param tracing a run that deleted something or failed is traced
     */
    public MessagingCleanupWorker(MessagingCleanupService cleanup, MessageTracing tracing) {
        this.cleanup = cleanup;
        this.tracing = tracing;
    }

    /** Deletes expired history; a failed batch is retried on the next run. */
    @Scheduled(
            initialDelayString = "${messaging.cleanup.initial-delay:PT1M}",
            fixedDelayString = "${messaging.cleanup.interval:PT10M}",
            scheduler = "messagingMaintenanceScheduler")
    public void clean() {
        try (var run = tracing.workerRun("MessagingCleanupWorker")) {
            clean(run);
        }
    }

    private void clean(MessageTracing.WorkerRun run) {
        try {
            var result = cleanup.run();
            if (result.any()) {
                run.begin();
                log.info(
                        "Messaging cleanup outbox={} receipts={} resolvedQuarantine={}",
                        result.outbox(),
                        result.receipts(),
                        result.quarantine());
            }
        } catch (RuntimeException failure) {
            run.failed(failure);
            log.warn("Messaging cleanup deferred error={}", failure.getClass().getSimpleName());
        }
    }
}
