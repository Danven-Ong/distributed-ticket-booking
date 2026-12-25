package com.danven.messaging.telemetry;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationPredicate;
import io.micrometer.observation.ObservationView;
import io.micrometer.tracing.Tracer;

import org.springframework.beans.factory.ObjectProvider;

/**
 * Drops observations that only add noise:
 *
 * <ul>
 *   <li>{@code tasks.scheduled.*}: every scheduler tick. Workers record their own span when they find work
 *       ({@link MessageTracing#workerRun}).
 *   <li>{@code spring.security.*}: internal spans that add nothing to the request's span.
 *   <li>{@code jdbc.*} outside any request, listener or worker pass: the SQL of an idle poll.
 * </ul>
 */
final class TelemetryNoiseFilter implements ObservationPredicate {
    private final ObjectProvider<Tracer> tracer;

    TelemetryNoiseFilter(ObjectProvider<Tracer> tracer) {
        this.tracer = tracer;
    }

    @Override
    public boolean test(String name, Observation.Context context) {
        if (name.startsWith("tasks.scheduled") || name.startsWith("spring.security.")) {
            return false;
        }
        if (name.startsWith("jdbc.") && !recorded(context.getParentObservation())) {
            var current = tracer.getIfAvailable();
            return current != null && current.currentSpan() != null;
        }
        return true;
    }

    /** A disabled parent (such as a scheduler tick dropped above) is a no-op observation, not real work. */
    private static boolean recorded(ObservationView parent) {
        return parent != null && !(parent instanceof Observation observation && observation.isNoop());
    }
}
