package com.danven.ticketbooking.platform.redis;

import io.lettuce.core.ClientOptions;
import io.micrometer.core.instrument.MeterRegistry;

import org.springframework.beans.factory.annotation.*;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.*;
import org.springframework.context.annotation.*;
import org.springframework.data.redis.connection.lettuce.*;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Duration;

/** Turns rate limiting on with {@code rate-limit.enabled}; without it no request is counted or refused. */
@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "rate-limit.enabled", havingValue = "true")
@EnableConfigurationProperties(RateLimiterConfiguration.Limits.class)
class RateLimiterConfiguration {
    /** The {@code rate-limit} settings. */
    @ConfigurationProperties("rate-limit")
    record Limits(RateLimiter.Limit holdsPerCustomer, RateLimiter.Limit holdsOverall, RateLimiter.Limit logins) {}

    /**
     * The same Redis as the availability cache, but with the limiter's own longer timeout. Not a default candidate, so
     * everything else keeps using the shared connection.
     */
    @Bean(defaultCandidate = false)
    @Qualifier("rateLimit")
    LettuceConnectionFactory rateLimitConnections(
            LettuceConnectionFactory shared, @Value("${rate-limit.timeout}") Duration timeout) {
        var client = shared.getClientConfiguration();
        var options = client.getClientOptions().orElseGet(ClientOptions::create);
        var patient =
                LettuceClientConfiguration.builder()
                        .commandTimeout(timeout)
                        .clientOptions(
                                options.mutate()
                                        .socketOptions(
                                                options.getSocketOptions().mutate().connectTimeout(timeout).build())
                                        .build());
        client.getClientResources().ifPresent(patient::clientResources);
        if (client.isUseSsl()) {
            patient.useSsl();
        }
        return new LettuceConnectionFactory(shared.getStandaloneConfiguration(), patient.build());
    }

    /** Runs before the copy reports itself ready. */
    @Bean
    ApplicationRunner rateLimitConnection(RateLimiter limiter) {
        return arguments -> limiter.connect();
    }

    @Bean
    RateLimiter rateLimiter(
            @Qualifier("rateLimit") LettuceConnectionFactory connections, Limits limits, MeterRegistry metrics) {
        return new RateLimiter(
                new StringRedisTemplate(connections), limits.holdsPerCustomer(), limits.holdsOverall(), limits.logins(), metrics);
    }
}
