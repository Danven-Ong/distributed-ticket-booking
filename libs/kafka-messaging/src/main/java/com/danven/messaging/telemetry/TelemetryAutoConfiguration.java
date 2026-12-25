package com.danven.messaging.telemetry;

import io.micrometer.observation.ObservationPredicate;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.exporter.SpanFilter;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Telemetry rules shared by every service, in one place: which observations are recorded at all, and what a span may
 * carry when it leaves the process. Lives in the messaging library because it is the one library all four services
 * share.
 */
@AutoConfiguration
@ConditionalOnClass(ObservationPredicate.class)
public class TelemetryAutoConfiguration {
    /**
     * @param tracer the service's tracer, when it has one
     * @return drops observations that only add noise or carry nothing allowed
     */
    @Bean
    public ObservationPredicate telemetryNoiseFilter(ObjectProvider<Tracer> tracer) {
        return new TelemetryNoiseFilter(tracer);
    }

    /** Only with the OpenTelemetry bridge, whose exported span data the filter rewrites. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "io.micrometer.tracing.otel.bridge.OtelFinishedSpan")
    static class Redaction {
        /**
         * @return removes exception messages, stack traces, raw URLs and bound values before export
         */
        @Bean
        SpanFilter redactingSpanFilter() {
            return new RedactingSpanFilter();
        }
    }
}
