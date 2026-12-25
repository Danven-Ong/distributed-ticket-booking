package com.danven.messaging.consumer;

import org.springframework.boot.health.contributor.AbstractHealthIndicator;
import org.springframework.boot.health.contributor.Health;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;

import java.util.TreeMap;

/**
 * DOWN while a partition is refused by {@link ConsumerPositionGuard}, or while a listener that should be running has
 * stopped. Part of the overall {@code /actuator/health}; deliberately not part of readiness, because HTTP work does
 * not depend on the consumers and an unready service would hide the problem behind a restart loop.
 */
public class MessagingListenerHealthIndicator extends AbstractHealthIndicator {
    private final ConsumerPositionGuard guard;
    private final KafkaListenerEndpointRegistry registry;

    /**
     * @param guard partition refusals
     * @param registry the service's listener containers
     */
    public MessagingListenerHealthIndicator(ConsumerPositionGuard guard, KafkaListenerEndpointRegistry registry) {
        super("Kafka listener health check failed");
        this.guard = guard;
        this.registry = registry;
    }

    @Override
    protected void doHealthCheck(Health.Builder health) {
        var stopped = new TreeMap<String, String>();
        for (var container : registry.getListenerContainers()) {
            if (container.isAutoStartup() && !container.isRunning()) {
                stopped.put(container.getListenerId(), "stopped");
            }
        }
        var refused = new TreeMap<>(guard.refusals());
        if (refused.isEmpty() && stopped.isEmpty()) {
            health.up();
        } else {
            health.down().withDetail("refusedPartitions", refused).withDetail("stoppedListeners", stopped);
        }
    }
}
