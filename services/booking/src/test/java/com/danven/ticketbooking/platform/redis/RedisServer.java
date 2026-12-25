package com.danven.ticketbooking.platform.redis;

import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.*;
import org.testcontainers.containers.GenericContainer;

import java.time.Duration;

/**
 * A real Redis for tests. Only tests of a failing Redis use Booking's own short timeout; the others wait longer, so a
 * busy machine cannot make them skip Redis.
 */
public final class RedisServer extends GenericContainer<RedisServer> {
    /** What Booking uses. */
    public static final Duration SHORT = Duration.ofMillis(100);

    public static final Duration PATIENT = Duration.ofSeconds(5);

    public RedisServer() {
        super("redis:8.12.2-alpine");
        withExposedPorts(6379);
    }

    /**
     * @param timeout longest wait for one command
     * @return one application copy's connection, already open: the first one can take longer than the timeout
     */
    public LettuceConnectionFactory connect(Duration timeout) {
        var factory =
                new LettuceConnectionFactory(
                        new RedisStandaloneConfiguration(getHost(), getMappedPort(6379)),
                        LettuceClientConfiguration.builder().commandTimeout(timeout).build());
        factory.afterPropertiesSet();
        factory.start();
        for (int attempt = 1; ; attempt++) {
            try {
                factory.getConnection().ping();
                return factory;
            } catch (DataAccessException slow) {
                if (attempt == 20) {
                    throw slow;
                }
            }
        }
    }
}
