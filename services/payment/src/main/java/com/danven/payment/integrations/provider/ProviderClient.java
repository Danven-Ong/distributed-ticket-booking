package com.danven.payment.integrations.provider;

import com.danven.payment.PaymentView;
import com.danven.payment.PaymentWork;
import com.danven.payment.ProviderObservation;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.java11.instrument.binder.jdk.MicrometerHttpClient;
import io.micrometer.observation.ObservationRegistry;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;

/** The only production component allowed to contact the provider simulator. */
@Component
public class ProviderClient implements AutoCloseable {
    /** The JDK client that owns connections and threads; closed on shutdown. */
    private final HttpClient transport;
    /** Observing wrapper calls go through; it does not close {@link #transport}. */
    private final HttpClient client;
    private final ObjectMapper json;
    private final URI base;
    private final String token;

    /**
     * @param json service serializer
     * @param base provider base URL
     * @param token provider credential
     * @param meters service meter registry
     * @param observations service observation registry; each provider call gets one CLIENT span
     */
    public ProviderClient(
            ObjectMapper json,
            @Value("${payment.provider-url}") URI base,
            @Value("${payment.provider-token}") String token,
            MeterRegistry meters,
            ObservationRegistry observations) {
        this.transport = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        this.client = MicrometerHttpClient.instrumentationBuilder(transport, meters)
                .observationRegistry(observations)
                .build();
        this.json = json;
        this.base = base;
        this.token = token;
    }

    /**
     * @param work committed payment identity
     * @return provider fact; no new ID is generated on retries
     */
    public ProviderObservation reconcile(PaymentWork work) throws IOException, InterruptedException {
        var payment = work.payment();
        String path = "/payments/" + payment.paymentId();
        var response = send("GET", path, null, payment.paymentId());
        if (response.statusCode() == 404 && payment.status().equals("PENDING")) {
            response =
                    send(
                            "PUT",
                            path,
                            json.writeValueAsString(
                                    Map.of(
                                            "amountMinor",
                                            payment.amountMinor(),
                                            "currency",
                                            payment.currency(),
                                            "deadline",
                                            payment.holdDeadline().toString())),
                            payment.paymentId());
        }
        var result = parse(response);
        validate(payment, result);
        if (payment.status().equals("REFUND_PENDING") && result.status().equals("SUCCEEDED")) {
            result = parse(send("PUT", path + "/refund", "{}", payment.paymentId()));
            validate(payment, result);
        }
        return result;
    }

    private void validate(PaymentView payment, ProviderObservation result) throws IOException {
        if (!payment.paymentId().equals(result.id())
                || payment.amountMinor() != result.amountMinor()
                || !payment.currency().equals(result.currency())) {
            throw new IOException("Provider binding mismatch");
        }
    }

    private HttpResponse<String> send(String method, String path, String body, UUID id)
            throws IOException, InterruptedException {
        var request =
                HttpRequest.newBuilder(base.resolve(path))
                        .timeout(Duration.ofSeconds(2))
                        .header("Authorization", "Bearer " + token)
                        .header("Content-Type", "application/json")
                        .header("X-Request-ID", id.toString())
                        .method(
                                method,
                                body == null
                                        ? HttpRequest.BodyPublishers.noBody()
                                        : HttpRequest.BodyPublishers.ofString(body))
                        .build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private ProviderObservation parse(HttpResponse<String> response) throws IOException {
        if (response.statusCode() != 200) {
            throw new IOException("Provider HTTP " + response.statusCode());
        }
        try {
            var result = json.readValue(response.body(), ProviderObservation.class);
            if (result.id() == null
                    || result.currency() == null
                    || !Set.of("PENDING", "DECLINED", "SUCCEEDED", "REFUNDED").contains(result.status())) {
                throw new IllegalArgumentException("Invalid result");
            }
            return result;
        } catch (RuntimeException e) {
            throw new IOException("Invalid provider response", e);
        }
    }

    @Override
    public void close() {
        // MicrometerHttpClient does not delegate close(); closing it alone would leave the JDK client running.
        transport.close();
    }
}
