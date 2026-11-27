package com.danven.payment.messaging;

import jakarta.annotation.PreDestroy;

import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.TimeUnit;

/** Bounded outbox publisher; every send is outside DB locks and keeps the persisted key, bytes and identity. */
@Component
@ConditionalOnProperty(name = "payment.messaging.enabled", havingValue = "true")
public class OutboxRelayWorker {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelayWorker.class);
    private final MessagingService messages;
    private final KafkaTemplate<String, byte[]> publisher;
    private final int maxRecords;
    private final long budgetNanos;
    private volatile boolean stopped;

    /**
     * @param messages service-owned claim/fencing transactions
     * @param publisher managed byte publisher
     * @param maxRecords finite claim count per invocation, between 1 and 16
     * @param budget elapsed budget checked between sends; a single bounded send can exceed it
     */
    public OutboxRelayWorker(
            MessagingService messages,
            KafkaTemplate<String, byte[]> publisher,
            @Value("${payment.messaging.relay-max-records:16}") int maxRecords,
            @Value("${payment.messaging.relay-budget:PT0.25S}") Duration budget) {
        if (maxRecords < 1
                || maxRecords > 16
                || budget.isZero()
                || budget.isNegative()
                || budget.compareTo(Duration.ofMillis(250)) > 0) {
            throw new IllegalArgumentException("Relay budget must be positive and at most 16 records / 250 ms");
        }
        this.messages = messages;
        this.publisher = publisher;
        this.maxRecords = maxRecords;
        this.budgetNanos = budget.toNanos();
    }

    /** Claims individually; a slow/failed send ends the invocation without claiming a waiting batch. */
    @Scheduled(fixedDelayString = "${payment.messaging.relay-delay-ms:200}", scheduler = "outboxRelayScheduler")
    public synchronized void relay() {
        long started = System.nanoTime();
        for (int sent = 0; !stopped && sent < maxRecords; sent++) {
            if (sent > 0 && System.nanoTime() - started >= budgetNanos) {
                return;
            }
            OutboxDelivery work = null;
            try {
                work = messages.claim();
                if (work == null) {
                    return;
                }
                publisher
                        .send(work.topic(), work.aggregate().toString(), work.body().getBytes(StandardCharsets.UTF_8))
                        .get(8, TimeUnit.SECONDS);
                messages.published(work);
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                if (work != null) {
                    try {
                        messages.failed(work);
                    } catch (RuntimeException unavailable) {
                        log.warn("Outbox retry update unavailable messageId={}; lease will expire", work.id());
                    }
                }
                log.warn(
                        "Outbox publication deferred messageId={} error={}",
                        work == null ? null : work.id(),
                        failure.getClass().getSimpleName());
                return;
            }
        }
    }

    /** Stops new claims and waits for an in-flight bounded invocation before producer destruction. */
    @PreDestroy
    public void close() {
        stopped = true;
        synchronized (this) {
            /* fence completion of any in-flight invocation */
        }
    }
}
