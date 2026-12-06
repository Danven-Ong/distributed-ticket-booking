package com.danven.messaging;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

/**
 * Decides operator requests to acknowledge lost sequences, then applies parked messages whose predecessor has arrived
 * (or was acknowledged lost), on the maintenance scheduler, never on listener, business or relay threads. Registered by
 * {@link MessagingAutoConfiguration}.
 */
public class ParkedMessageWorker {
    private static final Logger log = LoggerFactory.getLogger(ParkedMessageWorker.class);
    private static final int MAX_STREAMS_PER_RUN = 50;
    private static final int MAX_LOST_SEQUENCE_REQUESTS = 20;
    private final StreamParkingService parking;
    private final LostSequenceService lostSequences;

    /**
     * @param parking parking decisions and drain
     * @param lostSequences operator acknowledgements of lost sequences
     */
    public ParkedMessageWorker(StreamParkingService parking, LostSequenceService lostSequences) {
        this.parking = parking;
        this.lostSequences = lostSequences;
    }

    /**
     * Decides up to twenty acknowledgement requests, then drains up to fifty ready streams; a failed message stays
     * parked for the next run.
     */
    @Scheduled(
            initialDelayString = "${messaging.parking.initial-delay:PT5S}",
            fixedDelayString = "${messaging.parking.drain-interval:PT2S}",
            scheduler = "messagingMaintenanceScheduler")
    public void drain() {
        try {
            lostSequences.acknowledgeRequested(MAX_LOST_SEQUENCE_REQUESTS);
        } catch (RuntimeException failure) {
            log.warn("Lost-sequence requests deferred error={}", failure.getClass().getSimpleName());
        }
        try {
            parking.drain(MAX_STREAMS_PER_RUN);
        } catch (RuntimeException failure) {
            log.warn("Parked message drain deferred error={}", failure.getClass().getSimpleName());
        }
    }
}
