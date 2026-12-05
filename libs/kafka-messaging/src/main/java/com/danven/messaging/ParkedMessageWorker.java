package com.danven.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Applies parked messages whose predecessor has arrived, on the maintenance scheduler, never on listener, business or
 * relay threads. Registered by {@link MessagingAutoConfiguration}.
 */
public class ParkedMessageWorker {
    private static final Logger log = LoggerFactory.getLogger(ParkedMessageWorker.class);
    private static final int MAX_STREAMS_PER_RUN = 50;
    private final StreamParkingService parking;

    /**
     * @param parking parking decisions and drain
     */
    public ParkedMessageWorker(StreamParkingService parking) {
        this.parking = parking;
    }

    /** Drains up to fifty ready streams; a failed message stays parked for the next run. */
    @Scheduled(
            initialDelayString = "${messaging.parking.initial-delay:PT5S}",
            fixedDelayString = "${messaging.parking.drain-interval:PT2S}",
            scheduler = "messagingMaintenanceScheduler")
    public void drain() {
        try {
            parking.drain(MAX_STREAMS_PER_RUN);
        } catch (RuntimeException failure) {
            log.warn("Parked message drain deferred error={}", failure.getClass().getSimpleName());
        }
    }
}
