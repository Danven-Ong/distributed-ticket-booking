package com.danven.ticketbooking.messaging;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.listener.*;

import java.time.Duration;
import java.util.*;

/** Retries unfinished records without skipping offsets or blocking unrelated assigned partitions. */
public final class KafkaRetryErrorHandler implements CommonErrorHandler {
    private static final Logger log = LoggerFactory.getLogger(KafkaRetryErrorHandler.class);
    private final ListenerContainerPauseService pauses;

    /**
     * @param pauses Spring-managed partition pause/resume service
     */
    public KafkaRetryErrorHandler(ListenerContainerPauseService pauses) {
        this.pauses = pauses;
    }

    @Override
    public boolean seeksAfterHandling() {
        return true;
    }

    @Override
    public boolean isAckAfterHandle() {
        return false;
    }

    /**
     * Rewinds unfinished records before pausing only the failed partition for two seconds.
     *
     * @param failure listener or database error; valid records remain retryable without an exhaustion skip
     * @param records failed record followed by any unprocessed records
     * @param consumer consumer on its owning listener thread
     * @param container owning Spring container, which continues polling healthy partitions
     */
    @Override
    public void handleRemaining(
            Exception failure,
            List<ConsumerRecord<?, ?>> records,
            Consumer<?, ?> consumer,
            MessageListenerContainer container) {
        if (records.isEmpty()) {
            throw new IllegalStateException("Retry requires a source record", failure);
        }
        var offsets = new LinkedHashMap<TopicPartition, Long>();
        for (var record : records) {
            offsets.putIfAbsent(new TopicPartition(record.topic(), record.partition()), record.offset());
        }
        offsets.forEach(consumer::seek);
        var first = records.getFirst();
        var failed = new TopicPartition(first.topic(), first.partition());
        pauses.pausePartition(container, failed, Duration.ofSeconds(2));
        log.warn(
                "Kafka work deferred topic={} partition={} offset={} error={}",
                first.topic(),
                first.partition(),
                first.offset(),
                failure.getClass().getSimpleName());
    }
}
