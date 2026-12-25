package com.danven.messaging.telemetry;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationPredicate;
import io.micrometer.observation.ObservationView;
import io.micrometer.tracing.Tracer;

import org.springframework.beans.factory.ObjectProvider;

/**
 * Decides which observations are recorded at all (traces and the timers that come with them):
 *
 * <ul>
 *   <li>{@code tasks.scheduled.*}: every scheduler tick, including empty polls. Workers record their own span only for
 *       a pass that found work ({@link MessageTracing#workerRun}).
 *   <li>{@code spring.security.*}: four internal spans per request that carry nothing the server span does not.
 *   <li>{@code jdbc.*} with no current span or observation: the SQL of an idle poll, which would otherwise be a trace
 *       of its own every few hundred milliseconds. SQL inside a request, a listener or a worker pass is kept.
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
