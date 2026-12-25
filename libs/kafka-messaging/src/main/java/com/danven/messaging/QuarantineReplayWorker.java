package com.danven.messaging;

import com.danven.messaging.config.MessagingAutoConfiguration;
import com.danven.messaging.telemetry.MessageTracing;
import org.slf4j.*;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Picks up operator replay requests on the maintenance scheduler, never on listener, business or relay threads.
 * Registered by {@link MessagingAutoConfiguration} when the service has at least one {@link QuarantineReplayHandler}.
 */
public class QuarantineReplayWorker {
    private static final Logger log = LoggerFactory.getLogger(QuarantineReplayWorker.class);
    private static final int MAX_PER_RUN = 10;
    private final QuarantineReplayService replays;
    private final MessageTracing tracing;

    /**
     * @param replays claim, dispatch and resolution
     */
    public QuarantineReplayWorker(QuarantineReplayService replays) {
        this(replays, MessageTracing.noop());
    }

    /**
     * @param replays claim, dispatch and resolution
     * @param tracing a run that claimed a request, or failed, is traced
     */
    public QuarantineReplayWorker(QuarantineReplayService replays, MessageTracing tracing) {
        this.replays = replays;
        this.tracing = tracing;
    }

    /** Replays up to ten requested records; an infrastructure failure keeps the request for the next run. */
    @Scheduled(
            initialDelayString = "${messaging.replay.initial-delay:PT5S}",
            fixedDelayString = "${messaging.replay.interval:PT5S}",
            scheduler = "messagingMaintenanceScheduler")
    public void replay() {
        try (var run = tracing.workerRun("QuarantineReplayWorker")) {
            try {
                for (int i = 0; i < MAX_PER_RUN && replays.replayNext(run::begin).isPresent(); i++) {
                    // Each replay commits on its own.
                }
            } catch (RuntimeException failure) {
                run.failed(failure);
                log.warn("Quarantine replay deferred error={}", failure.getClass().getSimpleName());
            }
        }
    }
}
