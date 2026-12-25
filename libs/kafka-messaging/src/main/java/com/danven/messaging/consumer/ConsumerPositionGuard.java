package com.danven.messaging.consumer;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Collection;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Decides where a consumer starts on each assigned partition, because workflow consumers run with
 * {@code auto.offset.reset=none} and never pick a start position by themselves.
 *
 * <ul>
 *   <li>No committed offset and no start record: a genuinely new group. Commit the log start, then record it.
 *   <li>Committed offset and no start record: a partition consumed before this guard existed. Adopt the offset.
 *   <li>No committed offset but a start record: the group had consumed here and its saved position is gone (offsets
 *       expired or deleted). Refuse.
 *   <li>Committed offset below the log start: Kafka deleted records this group never read. Refuse.
 * </ul>
 *
 * A refused partition is paused at its saved position (or its recorded start), so nothing on it is fetched and nothing
 * is skipped, while the service's other partitions keep flowing. The refusal is logged at ERROR and reported by
 * {@link MessagingListenerHealthIndicator} until an operator acknowledges the loss with
 * {@code scripts/messaging-offsets.ps1} and the service restarts.
 *
 * <p>Runs ahead of Spring's own assignment handling ({@link #install}): Spring asks the client for every assigned
 * partition's position before it calls container rebalance listeners, and {@code none} refuses that for a partition
 * nobody has positioned yet.
 */
public class ConsumerPositionGuard {
    private static final Logger log = LoggerFactory.getLogger(ConsumerPositionGuard.class);
    private final ConsumerStartRepository starts;
    private final Map<String, String> refusals = new ConcurrentHashMap<>();

    /**
     * @param starts the service database's start records
     */
    public ConsumerPositionGuard(ConsumerStartRepository starts) {
        this.starts = starts;
    }

    /**
     * Puts this guard in front of every rebalance listener the container subscribes with.
     *
     * @param factory the workflow consumer factory
     */
    public void install(DefaultKafkaConsumerFactory<String, byte[]> factory) {
        factory.addPostProcessor(this::wrap);
    }

    @SuppressWarnings("unchecked")
    private <K, V> Consumer<K, V> wrap(Consumer<K, V> consumer) {
        return (Consumer<K, V>)
                Proxy.newProxyInstance(
                        Consumer.class.getClassLoader(),
                        new Class<?>[] {Consumer.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("subscribe")
                                    && args != null
                                    && args.length == 2
                                    && args[1] instanceof ConsumerRebalanceListener spring) {
                                args = new Object[] {args[0], guarded(consumer, spring)};
                            }
                            try {
                                return method.invoke(consumer, args);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private ConsumerRebalanceListener guarded(Consumer<?, ?> consumer, ConsumerRebalanceListener spring) {
        return new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                ConsumerPositionGuard.this.onPartitionsAssigned(consumer, partitions);
                spring.onPartitionsAssigned(partitions);
            }

            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                spring.onPartitionsRevoked(partitions);
            }

            @Override
            public void onPartitionsLost(Collection<TopicPartition> partitions) {
                spring.onPartitionsLost(partitions);
            }
        };
    }

    /**
     * Positions every newly assigned partition, or pauses it when its position cannot be trusted.
     *
     * @param consumer the real consumer, on its listener thread
     * @param partitions newly assigned partitions
     */
    public void onPartitionsAssigned(Consumer<?, ?> consumer, Collection<TopicPartition> partitions) {
        if (partitions.isEmpty()) {
            return;
        }
        String group = consumer.groupMetadata().groupId();
        Map<TopicPartition, OffsetAndMetadata> committed = consumer.committed(Set.copyOf(partitions));
        Map<TopicPartition, Long> logStart = consumer.beginningOffsets(partitions);
        for (var partition : partitions) {
            var saved = committed.get(partition);
            long start = logStart.get(partition);
            var record = starts.startedAt(group, partition.topic(), partition.partition());
            if (saved != null) {
                if (saved.offset() < start) {
                    refuse(consumer, group, partition, saved.offset(), "committed offset " + saved.offset()
                            + " is below the log start " + start + ": records " + saved.offset() + ".." + (start - 1)
                            + " were deleted unread");
                    continue;
                }
                if (record.isEmpty()) {
                    starts.record(group, partition.topic(), partition.partition(), saved.offset(), true);
                }
                refusals.remove(key(group, partition));
            } else if (record.isPresent()) {
                refuse(consumer, group, partition, start, "no committed offset, but this group started here at offset "
                        + record.get() + ": its saved position was expired or deleted");
            } else {
                // Commit first: a start record without a committed offset would read as lost data after a crash.
                consumer.commitSync(Map.of(partition, new OffsetAndMetadata(start)));
                consumer.seek(partition, start);
                starts.record(group, partition.topic(), partition.partition(), start, false);
                log.info(
                        "Kafka consumer initialized group={} topic={} partition={} offset={}",
                        group,
                        partition.topic(),
                        partition.partition(),
                        start);
            }
        }
    }

    /**
     * Records a refusal reported by the Kafka client itself, such as a position that fell below the log start while
     * the partition was blocked.
     *
     * @param group consumer group
     * @param partitions affected partitions
     * @param reason client diagnostic
     */
    public void refusedByClient(String group, Collection<TopicPartition> partitions, String reason) {
        for (var partition : partitions) {
            refuse(group, partition, reason);
        }
    }

    /** @return refused partitions ({@code group/topic-partition}) and why; empty while every partition is usable */
    public Map<String, String> refusals() {
        return Map.copyOf(refusals);
    }

    /** Pauses the partition at a position it never fetches from; the pause ends with the assignment. */
    private void refuse(Consumer<?, ?> consumer, String group, TopicPartition partition, long hold, String reason) {
        consumer.seek(partition, hold);
        consumer.pause(java.util.List.of(partition));
        refuse(group, partition, reason);
    }

    private void refuse(String group, TopicPartition partition, String reason) {
        if (refusals.put(key(group, partition), reason) == null) {
            log.error(
                    "Kafka partition refused group={} topic={} partition={} reason={}; nothing is skipped. Acknowledge"
                            + " the loss with scripts/messaging-offsets.ps1, then restart",
                    group,
                    partition.topic(),
                    partition.partition(),
                    reason);
        }
    }

    private static String key(String group, TopicPartition partition) {
        return group + "/" + partition;
    }
}
