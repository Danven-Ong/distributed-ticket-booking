package com.danven.messaging;

import com.danven.messaging.telemetry.MessageTracing;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Per-stream parking. A message whose predecessor is missing would otherwise hold its whole Kafka partition: every
 * later record, including unrelated aggregates, waits behind it. Once the gap has outlived its grace period (or the
 * stream already has a parked message) the record is copied into {@code messaging.parked_message} and its offset may
 * advance. Every later message of a parked stream parks too, so the stream keeps its order. When the missing
 * predecessor is applied, live or by quarantine replay, {@link #drain} applies the parked messages in sequence order
 * through the service's own processing path. No sequence is ever skipped.
 *
 * <p>A parked message holds no receipt: its receipt is written when it is applied, so applying it later is an ordinary
 * late delivery. A copy of a parked message (same identity, same bytes) is a no-op; the same identity with different
 * bytes is a conflict.
 */
public class StreamParkingService {
    private static final Logger log = LoggerFactory.getLogger(StreamParkingService.class);
    private static final int MAX_TRACKED_GAPS = 10_000;
    private final ParkedMessageRepository parked;
    private final MessagingRepository streams;
    private final MessageReceiptService receipts;
    private final TransactionTemplate tx;
    private final Supplier<List<QuarantineReplayHandler>> handlerSource;
    private volatile ReplayHandlers handlers;
    private final Duration grace;
    private final LongSupplier nanos;
    private final boolean available;
    private final Map<GapKey, Long> firstSeen = new ConcurrentHashMap<>();
    private MessageTracing tracing = MessageTracing.noop();

    /**
     * @param parked parking SQL
     * @param streams stream locks, shared with {@link MessageReceiptService}
     * @param receipts quarantine for a parked message that turns out invalid
     * @param tx transaction template whose manager owns the service datasource; handlers join its transaction
     * @param handlers the service's live processing paths, resolved on first drain (the listeners themselves depend on
     *     parking through {@link MessageDeliveryService})
     * @param grace how long a gap may hold its partition before the record parks
     * @param nanos monotonic clock, replaceable in tests
     */
    public StreamParkingService(
            ParkedMessageRepository parked,
            MessagingRepository streams,
            MessageReceiptService receipts,
            TransactionTemplate tx,
            Supplier<List<QuarantineReplayHandler>> handlers,
            Duration grace,
            LongSupplier nanos) {
        if (grace.isNegative()) {
            throw new IllegalArgumentException("messaging.parking.gap-grace must not be negative");
        }
        this.parked = parked;
        this.streams = streams;
        this.receipts = receipts;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.handlerSource = handlers;
        this.grace = grace;
        this.nanos = nanos;
        this.available = parked.available();
    }

    /**
     * Parks a record whose predecessor is missing, if its gap has outlived the grace period or its stream is already
     * parked. Decided under the stream lock, so a predecessor applied concurrently is never overtaken.
     *
     * @param gap the waiting message and its stream
     * @param topic source topic
     * @param partition source partition
     * @param offset source offset
     * @param key original Kafka key
     * @param raw exact original bytes
     * @return true if the record is durably parked (or already was) and its offset may advance; false to retry it
     * @throws InvalidMessageException the identity is already parked with different bytes
     */
    public boolean park(SequenceGapException.Gap gap, String topic, int partition, long offset, String key, byte[] raw) {
        if (!available) {
            return false;
        }
        var gapKey = new GapKey(gap.source(), gap.aggregate(), gap.sequence());
        long now = nanos.getAsLong();
        long seen = firstSeen.computeIfAbsent(gapKey, k -> now);
        boolean graceOver = now - seen >= grace.toNanos();
        Boolean result =
                tx.execute(
                        s -> {
                            streams.initializeStream(gap.source(), gap.aggregate());
                            var position = streams.lockStream(gap.source(), gap.aggregate());
                            if (gap.sequence() <= position.sequence() + 1) {
                                return false;
                            }
                            if (!graceOver && !parked.streamParked(gap.source(), gap.aggregate())) {
                                return false;
                            }
                            if (parked.park(gap, topic, partition, offset, key, raw) == 0
                                    && !gap.hash().equals(parked.parkedHash(gap.messageId()))) {
                                throw new InvalidMessageException("Parked message identity reused with different bytes");
                            }
                            return true;
                        });
        if (Boolean.TRUE.equals(result)) {
            firstSeen.remove(gapKey);
            log.warn(
                    "Kafka record parked behind a missing predecessor source={} aggregate={} sequence={} applied={}"
                            + " topic={} partition={} offset={}",
                    gap.source(),
                    gap.aggregate(),
                    gap.sequence(),
                    gap.applied(),
                    topic,
                    partition,
                    offset);
            return true;
        }
        forgetStaleGaps(now);
        return false;
    }

    /**
     * Applies parked messages whose turn has come, oldest stream first, each in its own transaction.
     *
     * @param maxStreams most streams to visit in this call
     * @return messages applied or moved to quarantine
     * @throws RuntimeException an infrastructure failure; the message stays parked for the next run
     */
    public int drain(int maxStreams) {
        return drain(maxStreams, () -> {});
    }

    /**
     * Applies parked messages whose turn has come, oldest stream first, each in its own transaction.
     *
     * @param maxStreams most streams to visit in this call
     * @param onWork called once, when at least one stream is ready, before any message is applied
     * @return messages applied or moved to quarantine
     * @throws RuntimeException an infrastructure failure; the message stays parked for the next run
     */
    public int drain(int maxStreams, Runnable onWork) {
        if (!available) {
            return 0;
        }
        int handled = 0;
        var ready = tx.execute(s -> parked.readyStreams(maxStreams));
        if (!ready.isEmpty()) {
            onWork.run();
        }
        for (var stream : ready) {
            Step step;
            while ((step = drainOne(stream)) == Step.APPLIED) {
                handled++;
            }
            if (step == Step.QUARANTINED) {
                handled++;
            }
        }
        return handled;
    }

    private Step drainOne(ParkedMessageRepository.Stream stream) {
        ParkedMessageRepository.ParkedRecord[] claimed = {null};
        try {
            return tx.execute(
                    s -> {
                        var record = parked.claimLowest(stream);
                        if (record.isEmpty()) {
                            return Step.WAITING;
                        }
                        claimed[0] = record.get();
                        var r = record.get();
                        tracing.runLinked(
                                r.topic() + " drain parked",
                                MessageTracing.Kind.CONSUMER,
                                r.traceParent(),
                                Map.of(
                                        "messaging.system", "kafka",
                                        "messaging.destination.name", r.topic(),
                                        "messaging.operation", "parked-drain"),
                                () -> {
                                    handlers().forTopic(r.topic()).replay(r.topic(), r.key(), r.raw());
                                    parked.markApplied(r.messageId());
                                });
                        log.info(
                                "Parked record applied source={} aggregate={} sequence={}",
                                stream.source(),
                                stream.aggregate(),
                                record.get().sequence());
                        return Step.APPLIED;
                    });
        } catch (SequenceGapException gap) {
            return Step.WAITING;
        } catch (InvalidMessageException | ReplayHandlers.UnsupportedTopicException invalid) {
            var record = claimed[0];
            // In its own span linked to the parked row, so the quarantine row keeps a context and a later replay
            // links back through the parking consumer to the producer.
            tracing.runLinked(
                    record.topic() + " quarantine parked",
                    MessageTracing.Kind.INTERNAL,
                    record.traceParent(),
                    Map.of(
                            "messaging.system", "kafka",
                            "messaging.destination.name", record.topic(),
                            "messaging.operation", "parked-quarantine"),
                    () -> tx.executeWithoutResult(
                            s -> {
                                receipts.quarantine(
                                        record.topic(),
                                        record.partition(),
                                        record.offset(),
                                        record.key(),
                                        record.raw(),
                                        invalid.getMessage());
                                parked.markQuarantined(record.messageId(), invalid.getMessage());
                            }));
            log.warn(
                    "Parked record quarantined source={} aggregate={} sequence={} reason={}",
                    stream.source(),
                    stream.aggregate(),
                    record.sequence(),
                    invalid.getMessage());
            return Step.QUARANTINED;
        } catch (RuntimeException failure) {
            if (claimed[0] != null) {
                try {
                    tx.executeWithoutResult(
                            s -> parked.recordError(claimed[0].messageId(), failure.getClass().getSimpleName()));
                } catch (RuntimeException unavailable) {
                    failure.addSuppressed(unavailable);
                }
            }
            throw failure;
        }
    }

    /**
     * @return parked stream count, parked message count and oldest parked age in seconds; empty without parking
     */
    public Map<String, Object> diagnostics() {
        return available ? parked.diagnostics() : Map.of();
    }

    /**
     * @param tracing each drained message runs in a new trace linked to the span that parked it
     * @return this service
     */
    public StreamParkingService withTracing(MessageTracing tracing) {
        this.tracing = tracing;
        return this;
    }

    private ReplayHandlers handlers() {
        var resolved = handlers;
        if (resolved == null) {
            resolved = new ReplayHandlers(handlerSource.get());
            handlers = resolved;
        }
        return resolved;
    }

    private void forgetStaleGaps(long now) {
        if (firstSeen.size() > MAX_TRACKED_GAPS) {
            long horizon = Math.max(grace.toNanos(), Duration.ofMinutes(1).toNanos()) * 10;
            firstSeen.values().removeIf(seen -> now - seen > horizon);
        }
    }

    private enum Step {
        APPLIED,
        QUARANTINED,
        WAITING
    }

    private record GapKey(String source, UUID aggregate, long sequence) {}
}
