package com.danven.payment.integrations.provider;

import static org.assertj.core.api.Assertions.*;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;

/** The observing wrapper does not delegate close(), so shutdown must close the JDK client itself. */
class ProviderClientTest {
    @Test
    void closingStopsTheUnderlyingJdkClient() throws Exception {
        var client = new ProviderClient(
                new ObjectMapper(),
                URI.create("http://localhost:1"),
                "test-provider-token",
                new SimpleMeterRegistry(),
                ObservationRegistry.create());
        var field = ProviderClient.class.getDeclaredField("transport");
        field.setAccessible(true);
        var transport = (HttpClient) field.get(client);

        client.close();

        assertThat(transport.isTerminated()).isTrue();
    }
}
