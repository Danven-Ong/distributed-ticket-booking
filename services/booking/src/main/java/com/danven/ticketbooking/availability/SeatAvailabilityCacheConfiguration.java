package com.danven.ticketbooking.availability;

import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.*;
import org.springframework.data.redis.core.StringRedisTemplate;

import tools.jackson.databind.ObjectMapper;

import java.time.Duration;

/** Turns the availability cache on with {@code availability.cache.enabled}; without it every read is live. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "availability.cache.enabled", havingValue = "true")
class SeatAvailabilityCacheConfiguration {
    /**
     * @param lifetime {@code availability.cache.lifetime}
     */
    @Bean
    SeatAvailabilityCache seatAvailabilityCache(
            StringRedisTemplate redis,
            ObjectMapper json,
            @Value("${availability.cache.lifetime}") Duration lifetime,
            MeterRegistry metrics) {
        return new SeatAvailabilityCache(redis, json, lifetime, metrics);
    }
}
