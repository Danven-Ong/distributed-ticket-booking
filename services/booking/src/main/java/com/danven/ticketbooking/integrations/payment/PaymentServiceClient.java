package com.danven.ticketbooking.integrations.payment;

import com.danven.ticketbooking.booking.PaymentCommand;
import com.danven.ticketbooking.booking.PaymentObservation;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import tools.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.*;
import java.time.*;
import java.util.*;

/** Versioned HTTP contract only: this application has no provider client or payment persistence classes. */
@Component
public class PaymentServiceClient implements AutoCloseable {
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
    private final ObjectMapper json;
    private final URI base;
    private final String token;

    public PaymentServiceClient(
            ObjectMapper json,
            @Value("${payment.url:http://localhost:8082}") URI base,
            @Value("${payment.token:booking-payment-local}") String token) {
        this.json = json;
        this.base = base;
        this.token = token;
    }

    /**
     * @param work committed booking command
     * @return explicit acceptance rejection or a payment-owned observation
     */
    public Observation reconcile(PaymentCommand work) throws IOException, InterruptedException {
        HttpResponse<String> response;
        if (work.phase().equals("HANDOFF")) {
            var input = new LinkedHashMap<String, Object>();
            input.put("amountMinor", work.amount());
            input.put("currency", work.currency());
            input.put("holdDeadline", work.deadline().toString());
            input.put("previousPaymentId", work.previous());
            response =
                    send(
                            "POST",
                            "/internal/v1/checkouts/" + work.checkout() + "/attempts",
                            input,
                            work.id(),
                            work.id());
            if (response.statusCode() == 409
                    && "DEADLINE_EXPIRED".equals(json.readTree(response.body()).path("code").asText())) {
                return new Observation(null, true);
            }
        } else if (work.phase().equals("REFUND")) {
            response =
                    send(
                            "POST",
                            "/internal/v1/payments/" + work.payment() + "/refunds",
                            Map.of("checkoutId", work.checkout()),
                            work.refundCommand(),
                            work.id());
        } else {
            response = send("GET", "/internal/v1/payments/" + work.payment(), null, null, work.id());
        }
        if (!Set.of(200, 201, 202).contains(response.statusCode())) {
            throw new IOException("Payment service HTTP " + response.statusCode());
        }
        try {
            var result = json.readValue(response.body(), PaymentObservation.class);
            if (result.checkoutId() == null
                    || result.paymentId() == null
                    || result.holdDeadline() == null
                    || result.currency() == null
                    || result.version() < 0
                    || !Set.of("PENDING", "DECLINED", "SUCCEEDED", "REFUND_PENDING", "REFUNDED")
                            .contains(result.status())) {
                throw new IllegalArgumentException("Invalid observation");
            }
            return new Observation(result, false);
        } catch (RuntimeException e) {
            throw new IOException("Invalid payment service response", e);
        }
    }

    private HttpResponse<String> send(String method, String path, Object body, UUID key, UUID requestId)
            throws IOException, InterruptedException {
        var request =
                HttpRequest.newBuilder(base.resolve(path))
                        .timeout(Duration.ofSeconds(2))
                        .header("Authorization", "Bearer " + token)
                        .header("Content-Type", "application/json")
                        .header("X-Request-ID", requestId.toString());
        if (key != null) {
            request.header("Idempotency-Key", key.toString());
        }
        return client.send(
                request.method(
                                method,
                                body == null
                                        ? HttpRequest.BodyPublishers.noBody()
                                        : HttpRequest.BodyPublishers.ofString(json.writeValueAsString(body)))
                        .build(),
                HttpResponse.BodyHandlers.ofString());
    }

    @Override
    public void close() {
        client.close();
    }

    public record Observation(PaymentObservation result, boolean deadlineRejected) {}
}
