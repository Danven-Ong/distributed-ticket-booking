package com.danven.messaging;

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

    /**
     * @param replays claim, dispatch and resolution
     */
    public QuarantineReplayWorker(QuarantineReplayService replays) {
        this.replays = replays;
    }

    /** Replays up to ten requested records; an infrastructure failure keeps the request for the next run. */
    @Scheduled(
            initialDelayString = "${messaging.replay.initial-delay:PT5S}",
            fixedDelayString = "${messaging.replay.interval:PT5S}",
            scheduler = "messagingMaintenanceScheduler")
    public void replay() {
        try {
            for (int i = 0; i < MAX_PER_RUN && replays.replayNext().isPresent(); i++) {
                // Each replay commits on its own.
            }
        } catch (RuntimeException failure) {
            log.warn("Quarantine replay deferred error={}", failure.getClass().getSimpleName());
        }
    }
}
