package com.danven.messaging.telemetry;

import io.micrometer.tracing.Link;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.TraceContext;
import io.micrometer.tracing.Tracer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

/** {@link MessageTracing} over Micrometer Tracing, so the library does not depend on a particular tracer. */
public class MicrometerMessageTracing implements MessageTracing {
    private static final Logger log = LoggerFactory.getLogger(MicrometerMessageTracing.class);
    private final Tracer tracer;

    /**
     * @param tracer the service's tracer
     */
    public MicrometerMessageTracing(Tracer tracer) {
        this.tracer = tracer;
    }

    @Override
    public String currentTraceparent() {
        try {
            Span span = tracer.currentSpan();
            if (span == null || span.isNoop()) {
                return null;
            }
            TraceContext context = span.context();
            if (!Boolean.TRUE.equals(context.sampled())) {
                return null;
            }
            return MessageTracing.valid("00-" + context.traceId() + "-" + context.spanId() + "-01");
        } catch (RuntimeException failure) {
            log.debug("Trace context unavailable error={}", failure.getClass().getSimpleName());
            return null;
        }
    }

    @Override
    public <T> T inLinkedSpan(String name, Kind kind, String link, Map<String, String> attributes, Supplier<T> work) {
        Span span;
        try {
            // No explicit parent: the current worker run, if any, becomes the parent; listener threads have none.
            var builder = tracer.spanBuilder().name(name);
            if (kind != Kind.INTERNAL) {
                builder.kind(kind(kind));
            }
            String context = MessageTracing.valid(link);
            if (context != null) {
                builder.addLink(new Link(linkedContext(context)));
            } else if (link != null) {
                builder.tag("messaging.trace_link", "invalid");
            }
            attributes.forEach(builder::tag);
            span = builder.start();
        } catch (RuntimeException failure) {
            log.debug("Span not started name={} error={}", name, failure.getClass().getSimpleName());
            return work.get();
        }
        try (var scope = tracer.withSpan(span)) {
            return work.get();
        } catch (RuntimeException | Error failure) {
            error(span, failure instanceof CheckedFailure checked ? checked.original() : failure);
            throw failure;
        } finally {
            span.end();
        }
    }

    @Override
    public void tagCurrent(Map<String, String> attributes) {
        try {
            Span span = tracer.currentSpan();
            if (span == null || span.isNoop()) {
                return;
            }
            attributes.forEach((key, value) -> {
                if (value != null) {
                    span.tag(key, value);
                }
            });
        } catch (RuntimeException failure) {
            log.debug("Span attributes not added error={}", failure.getClass().getSimpleName());
        }
    }

    @Override
    public WorkerRun workerRun(String worker) {
        return new Run(worker, Instant.now());
    }

    /** Records the failure; its message and stack are removed before export by {@link RedactingSpanFilter}. */
    private static void error(Span span, Throwable failure) {
        span.tag("error.type", failure.getClass().getName());
        span.error(failure);
    }

    /** A worker pass whose span starts lazily, backdated to the start of the pass. Confined to the worker thread. */
    private final class Run implements WorkerRun {
        private final String worker;
        private final Instant started;
        private Span span;
        private Tracer.SpanInScope scope;
        private boolean tried;

        Run(String worker, Instant started) {
            this.worker = worker;
            this.started = started;
        }

        @Override
        public void begin() {
            if (tried) {
                return;
            }
            tried = true;
            try {
                span = tracer.spanBuilder()
                        .name("worker " + worker)
                        .setNoParent()
                        .tag("worker", worker)
                        .startTimestamp(ChronoUnit.MICROS.between(Instant.EPOCH, started), TimeUnit.MICROSECONDS)
                        .start();
                scope = tracer.withSpan(span);
            } catch (RuntimeException failure) {
                log.debug("Worker span not started worker={} error={}", worker, failure.getClass().getSimpleName());
            }
        }

        @Override
        public void failed(Throwable failure) {
            begin();
            if (span != null) {
                error(span, failure);
            }
        }

        @Override
        public void close() {
            try {
                if (scope != null) {
                    scope.close();
                }
                if (span != null) {
                    span.end();
                }
            } catch (RuntimeException failure) {
                log.debug("Worker span not ended worker={} error={}", worker, failure.getClass().getSimpleName());
            }
        }
    }

    private TraceContext linkedContext(String traceparent) {
        // 00-<trace>-<span>-<flags>, already validated.
        return tracer.traceContextBuilder()
                .traceId(traceparent.substring(3, 35))
                .spanId(traceparent.substring(36, 52))
                .sampled((Integer.parseInt(traceparent.substring(53, 55), 16) & 1) == 1)
                .build();
    }

    private static Span.Kind kind(Kind kind) {
        return switch (kind) {
            case PRODUCER -> Span.Kind.PRODUCER;
            case CONSUMER -> Span.Kind.CONSUMER;
            case INTERNAL -> throw new IllegalArgumentException("Internal spans set no kind");
        };
    }
}
