package com.danven.messaging;

import com.danven.messaging.config.MessagingAutoConfiguration;
import com.danven.messaging.telemetry.MessageTracing;
import jakarta.annotation.PreDestroy;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.*;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Bounded outbox publisher; every send is outside DB locks and keeps the persisted key, bytes and identity. Registered
 * by {@link MessagingAutoConfiguration}.
 *
 * <p>Messages go out one at a time, in bounded batches. A full batch is followed at once by the next one; the relay
 * rests for {@code messaging.relay-delay-ms} only when nothing is waiting or after an error.
 */
public class OutboxRelayWorker {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelayWorker.class);
    private final OutboxStore messages;
    private final KafkaTemplate<String, byte[]> publisher;
    private final int maxRecords;
    private final long budgetNanos;
    private final MessageTracing tracing;
    private volatile boolean stopped;

    /**
     * @param messages service-owned outbox claim/fencing transactions
     * @param publisher managed byte publisher
     * @param maxRecords finite claim count per batch, between 1 and 16
     * @param budget elapsed budget checked between sends; a single bounded send can exceed it
     */
    public OutboxRelayWorker(
            OutboxStore messages, KafkaTemplate<String, byte[]> publisher, int maxRecords, Duration budget) {
        this(messages, publisher, maxRecords, budget, MessageTracing.noop());
    }

    /**
     * @param messages service-owned outbox claim/fencing transactions
     * @param publisher managed byte publisher
     * @param maxRecords finite claim count per batch, between 1 and 16
     * @param budget elapsed budget checked between sends; a single bounded send can exceed it
     * @param tracing each send runs in a new PRODUCER trace linked to the span that staged the message, and that
     *     publish span's context travels as the {@code traceparent} header, so a consumer reaches the staging work
     *     through it: consumer -> publish (outbox wait) -> staging
     */
    public OutboxRelayWorker(
            OutboxStore messages,
            KafkaTemplate<String, byte[]> publisher,
            int maxRecords,
            Duration budget,
            MessageTracing tracing) {
        this.tracing = tracing;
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

    /** Sends batch after batch until nothing is waiting or one fails; the scheduler's delay is the rest. */
    @Scheduled(fixedDelayString = "${messaging.relay-delay-ms:200}", scheduler = "outboxRelayScheduler")
    void drain() {
        while (relay()) {
            // Straight to the next batch.
        }
    }

    /**
     * Sends one batch. Claims individually; a slow/failed send ends the batch without claiming the messages behind it.
     *
     * @return true if the batch reached its limit, so more may be waiting; false to rest first
     */
    public synchronized boolean relay() {
        try (var run = tracing.workerRun("OutboxRelayWorker")) {
            return relay(run);
        }
    }

    private boolean relay(MessageTracing.WorkerRun run) {
        long started = System.nanoTime();
        for (int sent = 0; !stopped && sent < maxRecords; sent++) {
            if (sent > 0 && System.nanoTime() - started >= budgetNanos) {
                return true;
            }
            OutboxDelivery work = null;
            try {
                work = messages.claim();
                if (work == null) {
                    return false;
                }
                run.begin();
                var claimed = work;
                tracing.runLinked(
                        claimed.topic() + " publish",
                        MessageTracing.Kind.PRODUCER,
                        claimed.traceParent(),
                        Map.of(
                                "messaging.system", "kafka",
                                "messaging.destination.name", claimed.topic(),
                                "messaging.outbox.wait_ms", Long.toString(claimed.waitMillis())),
                        () -> send(claimed));
                CrashPoints.reach("relay.after-send", work.topic(), work.id());
                messages.published(work);
            } catch (Exception thrown) {
                Exception failure = thrown instanceof MessageTracing.CheckedFailure send ? send.original() : thrown;
                run.failed(failure);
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
                return false;
            }
        }
        return !stopped;
    }

    private void send(OutboxDelivery work) {
        var record = new ProducerRecord<String, byte[]>(
                work.topic(), work.aggregate().toString(), work.body().getBytes(StandardCharsets.UTF_8));
        // The publish span, current here: rows staged before tracing existed still get a header to link to.
        String context = MessageTracing.valid(tracing.currentTraceparent());
        if (context != null) {
            record.headers().add(MessageTracing.HEADER, context.getBytes(StandardCharsets.US_ASCII));
        }
        try {
            publisher.send(record).get(8, TimeUnit.SECONDS);
        } catch (Exception failure) {
            throw new MessageTracing.CheckedFailure(failure);
        }
    }

    /** Stops new claims and waits for the send in progress before producer destruction. */
    @PreDestroy
    public void close() {
        stopped = true;
        synchronized (this) {
            /* fence completion of any batch in progress */
        }
    }
}
