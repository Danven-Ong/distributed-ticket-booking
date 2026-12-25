package com.danven.messaging.consumer;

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
    private final ConsumerPositionGuard guard;

    /**
     * @param pauses Spring-managed partition pause/resume service
     * @param guard receives positions the Kafka client refuses at runtime
     */
    public KafkaRetryErrorHandler(ListenerContainerPauseService pauses, ConsumerPositionGuard guard) {
        this.pauses = pauses;
        this.guard = guard;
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
     * A failure outside record processing. With {@code auto.offset.reset=none}, a position that falls below the log
     * start (records deleted while the partition was blocked) surfaces here: the client refuses to fetch it, so nothing
     * is skipped. Only the affected partitions are paused and reported; the others keep flowing.
     *
     * @param failure poll or commit failure
     * @param consumer consumer on its owning listener thread
     * @param container owning Spring container
     * @param batchListener unused; listeners are record listeners
     */
    @Override
    public void handleOtherException(
            Exception failure, Consumer<?, ?> consumer, MessageListenerContainer container, boolean batchListener) {
        if (failure instanceof InvalidOffsetException invalid) {
            consumer.pause(invalid.partitions());
            guard.refusedByClient(
                    consumer.groupMetadata().groupId(),
                    invalid.partitions(),
                    invalid.getClass().getSimpleName() + ": " + invalid.getMessage());
            return;
        }
        log.error("Kafka consumer failure outside record processing error={}", failure.toString());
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
