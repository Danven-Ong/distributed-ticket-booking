package com.danven.reporting;

import com.danven.messaging.telemetry.MessageTracing;
import com.danven.reporting.messaging.ReportingFactContracts;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.*;
import java.util.concurrent.TimeUnit;

/**
 * Samples Reporting's consumer lag per source topic (end offsets minus the group's committed offsets) and ends a
 * rebuild once both sources are caught up. Kafka calls run outside any database transaction; a failed or partial
 * sample keeps the last complete one, which then ages into STALE.
 */
@Component
@ConditionalOnProperty(name = "messaging.enabled", havingValue = "true")
class SourceLagWorker {
    private static final Logger log = LoggerFactory.getLogger(SourceLagWorker.class);
    private static final Map<String, String> SOURCES =
            Map.of("booking", ReportingFactContracts.CHECKOUT_TOPIC, "payment", ReportingFactContracts.PAYMENT_TOPIC);
    private final Admin admin;
    private final KafkaListenerEndpointRegistry listeners;
    private final SourceStatusRepository status;
    private final TransactionTemplate tx;
    private final String group;
    private final MessageTracing tracing;

    SourceLagWorker(
            Admin admin,
            KafkaListenerEndpointRegistry listeners,
            SourceStatusRepository status,
            TransactionTemplate tx,
            @Value("${messaging.group}") String group,
            MessageTracing tracing) {
        this.admin = admin;
        this.listeners = listeners;
        this.status = status;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.group = group;
        this.tracing = tracing;
    }

    /** One complete sample of both topics, then a short status transaction. */
    @Scheduled(fixedDelayString = "${reporting.lag-interval-ms:5000}", initialDelayString = "${reporting.lag-interval-ms:5000}")
    void sample() {
        try (var run = tracing.workerRun("SourceLagWorker")) {
            sample(run);
        }
    }

    /** Traced only when a source is behind, a rebuild finishes or the sample fails; a caught-up sample is quiet. */
    private void sample(MessageTracing.WorkerRun run) {
        Map<String, Long> lag;
        try {
            lag = lag();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (Exception e) {
            run.failed(e);
            log.warn("Reporting lag sample failed; keeping the last complete sample error={}", e.getClass().getSimpleName());
            return;
        }
        boolean assigned = projectorAssigned();
        if (lag.values().stream().anyMatch(records -> records > 0)) {
            run.begin();
        }
        int finished = tx.execute(
                s -> {
                    lag.forEach((source, records) -> status.recordLag(source, records, assigned));
                    return status.finishRebuildIfCaughtUp();
                });
        if (finished > 0) {
            run.begin();
            log.info("Reporting rebuild caught up on both sources");
        }
    }

    private Map<String, Long> lag() throws Exception {
        var partitions = new ArrayList<TopicPartition>();
        admin.describeTopics(SOURCES.values()).allTopicNames().get(5, TimeUnit.SECONDS).forEach((topic, description) ->
                description.partitions().forEach(p -> partitions.add(new TopicPartition(topic, p.partition()))));
        var earliest = offsets(partitions, OffsetSpec.earliest());
        var latest = offsets(partitions, OffsetSpec.latest());
        Map<TopicPartition, OffsetAndMetadata> committed =
                admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
        var lag = new HashMap<String, Long>();
        SOURCES.forEach((source, topic) -> {
            long behind = 0;
            for (var partition : partitions) {
                if (!partition.topic().equals(topic)) {
                    continue;
                }
                var position = committed.get(partition);
                // A partition the group never committed is read from its earliest retained offset, never assumed done.
                long from = position == null ? earliest.get(partition) : position.offset();
                behind += Math.max(0, latest.get(partition) - from);
            }
            lag.put(source, behind);
        });
        return lag;
    }

    private Map<TopicPartition, Long> offsets(List<TopicPartition> partitions, OffsetSpec spec) throws Exception {
        var request = new HashMap<TopicPartition, OffsetSpec>();
        partitions.forEach(p -> request.put(p, spec));
        var result = new HashMap<TopicPartition, Long>();
        admin.listOffsets(request).all().get(5, TimeUnit.SECONDS).forEach((p, info) -> result.put(p, info.offset()));
        if (!result.keySet().containsAll(partitions)) {
            throw new IllegalStateException("Incomplete offset sample");
        }
        return result;
    }

    private boolean projectorAssigned() {
        var container = listeners.getListenerContainer("reporting-fact-listener");
        if (container == null || !container.isRunning()) {
            return false;
        }
        var assignment = container.getAssignedPartitions();
        return assignment != null && !assignment.isEmpty();
    }
}
