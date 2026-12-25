package com.danven.messaging;

import com.danven.messaging.telemetry.MessageTracing;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.util.Map;

/**
 * Applies operator requests to acknowledge a lost stream sequence. A message Kafka deleted before this consumer read it
 * leaves a gap no replay can fill; the stream's later messages park behind it forever. When the operator has shown the
 * original no longer exists anywhere (the producer's outbox no longer holds it), a request moves the stream past that
 * one sequence, and the parked messages drain in order on the same maintenance pass.
 *
 * <p>Each request is decided under the stream lock, in one transaction with the position change. It is refused unless
 * the stream's applied position is exactly one below the sequence, a later message is parked and none at the sequence
 * itself, the gap is older than the minimum age, and no unresolved quarantine row on the topic could be the missing
 * message. A copy of the sequence that arrives later is quarantined by {@link MessageReceiptService}, never applied.
 */
public class LostSequenceService {
    private static final Logger log = LoggerFactory.getLogger(LostSequenceService.class);
    private final LostSequenceRepository requests;
    private final MessagingRepository streams;
    private final TransactionTemplate tx;
    private final Duration minGapAge;
    private final boolean available;
    private MessageTracing tracing = MessageTracing.noop();

    /**
     * @param requests request SQL
     * @param streams stream locks, shared with {@link MessageReceiptService}
     * @param tx transaction template whose manager owns the service datasource
     * @param minGapAge how long the stream's oldest parked message must have waited before a loss may be acknowledged
     */
    public LostSequenceService(
            LostSequenceRepository requests, MessagingRepository streams, TransactionTemplate tx, Duration minGapAge) {
        if (minGapAge.isNegative()) {
            throw new IllegalArgumentException("messaging.lost-sequence.min-gap-age must not be negative");
        }
        this.requests = requests;
        this.streams = streams;
        this.tx = new TransactionTemplate(tx.getTransactionManager());
        this.tx.setTimeout(10);
        this.minGapAge = minGapAge;
        this.available = requests.available();
    }

    /**
     * Decides pending requests, oldest first, each in its own transaction. A request that fails for an infrastructure
     * reason is moved behind the others and the pass ends; it is retried on the next pass.
     *
     * @param max most requests to decide in this call
     * @return requests acknowledged
     */
    public int acknowledgeRequested(int max) {
        return acknowledgeRequested(max, () -> {});
    }

    /**
     * @param max most requests to decide in this call
     * @param onClaimed called each time a request is claimed, before it is decided; a worker starts its pass span here
     * @return requests acknowledged
     * @see #acknowledgeRequested(int)
     */
    public int acknowledgeRequested(int max, Runnable onClaimed) {
        if (!available) {
            return 0;
        }
        int acknowledged = 0;
        for (int i = 0; i < max; i++) {
            LostSequenceRepository.Request[] claimed = {null};
            Outcome outcome;
            try {
                outcome =
                        tx.execute(
                                s -> {
                                    var request = requests.claimPending();
                                    if (request.isEmpty()) {
                                        return Outcome.NONE;
                                    }
                                    claimed[0] = request.get();
                                    onClaimed.run();
                                    var r = request.get();
                                    return tracing.inLinkedSpan(
                                            "acknowledge lost sequence",
                                            MessageTracing.Kind.INTERNAL,
                                            null,
                                            Map.of("messaging.operation", "acknowledge-lost", "messaging.source", r.source()),
                                            () -> decide(r));
                                });
            } catch (RuntimeException failure) {
                if (claimed[0] != null) {
                    try {
                        tx.executeWithoutResult(s -> requests.postpone(claimed[0]));
                    } catch (RuntimeException unavailable) {
                        failure.addSuppressed(unavailable);
                    }
                }
                log.warn("Lost-sequence request deferred error={}", failure.getClass().getSimpleName());
                return acknowledged;
            }
            if (outcome == Outcome.NONE) {
                break;
            }
            if (outcome == Outcome.ACKNOWLEDGED) {
                acknowledged++;
            }
        }
        return acknowledged;
    }

    /**
     * @param tracing each decision runs in a span named for the operation
     * @return this service
     */
    public LostSequenceService withTracing(MessageTracing tracing) {
        this.tracing = tracing;
        return this;
    }

    private Outcome decide(LostSequenceRepository.Request request) {
        streams.initializeStream(request.source(), request.aggregate());
        var position = streams.lockStream(request.source(), request.aggregate());
        var evidence = requests.evidence(request);
        String refusal = refusal(request, position, evidence);
        if (refusal != null) {
            requests.refuse(request, refusal);
            log.info(
                    "Lost-sequence request refused source={} aggregate={} sequence={} reason={}",
                    request.source(),
                    request.aggregate(),
                    request.sequence(),
                    refusal);
            return Outcome.REFUSED;
        }
        streams.advanceStream(request.source(), request.aggregate(), request.sequence());
        requests.acknowledge(request);
        log.warn(
                "Stream sequence acknowledged lost; parked successors will apply source={} aggregate={} sequence={}",
                request.source(),
                request.aggregate(),
                request.sequence());
        return Outcome.ACKNOWLEDGED;
    }

    private String refusal(
            LostSequenceRepository.Request request,
            StreamPosition position,
            LostSequenceRepository.GapEvidence evidence) {
        long n = request.sequence();
        if (position.sequence() != n - 1) {
            return position.sequence() >= n
                    ? "Sequence " + n + " is already applied (position " + position.sequence() + ")"
                    : "Stream waits for sequence " + (position.sequence() + 1) + ", not " + n;
        }
        if (evidence.lowestParked() == null) {
            return "No parked message waits behind sequence " + n;
        }
        if (evidence.lowestParked() == n) {
            return "Sequence " + n + " is parked, not lost: it will drain";
        }
        if (evidence.parkedTopics() != 1 || !evidence.parkedTopic().equals(request.topic())) {
            return "Parked messages arrive on " + evidence.parkedTopic() + ", not " + request.topic();
        }
        if (evidence.oldestParkedAgeSeconds() < minGapAge.toSeconds()) {
            return "Gap is younger than " + minGapAge + ": the message may still be late";
        }
        if (evidence.unresolvedQuarantine()) {
            return "An unresolved quarantine row on " + request.topic() + " may be sequence " + n
                    + ": replay or resolve it first";
        }
        return null;
    }

    /**
     * @return acknowledged losses and pending requests; empty without the table
     */
    public Map<String, Object> diagnostics() {
        return available ? requests.diagnostics() : Map.of();
    }

    private enum Outcome {
        NONE,
        ACKNOWLEDGED,
        REFUSED
    }
}
