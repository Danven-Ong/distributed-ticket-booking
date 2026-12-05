package com.danven.systemtests;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.io.IOException;
import java.net.CookieManager;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * One customer's browser session against Booking's public API: session cookie, CSRF header and idempotency keys, as
 * the web client and the CI checkout smoke use them. A connection failure (Booking down or crashed) surfaces as
 * {@link IOException}, so a caller can retry with the same key.
 */
final class CustomerClient {
    static final JsonMapper JSON = JsonMapper.builder().build();
    private final String api;
    private final HttpClient http;
    private String csrfHeader;
    private String csrfToken;

    CustomerClient(String bookingBase) {
        this.api = bookingBase + "/api/v1";
        this.http =
                HttpClient.newBuilder()
                        .cookieHandler(new CookieManager())
                        .connectTimeout(Duration.ofSeconds(2))
                        .build();
    }

    CustomerClient login(String username) throws Exception {
        refreshCsrf();
        String form =
                Map.of("username", username, "password", "demo-password").entrySet().stream()
                        .map(e -> e.getKey() + "=" + URLEncoder.encode(e.getValue(), StandardCharsets.UTF_8))
                        .collect(Collectors.joining("&"));
        var response =
                http.send(
                        HttpRequest.newBuilder(URI.create(api + "/auth/login"))
                                .header(csrfHeader, csrfToken)
                                .header("Content-Type", "application/x-www-form-urlencoded")
                                .timeout(Duration.ofSeconds(10))
                                .POST(HttpRequest.BodyPublishers.ofString(form))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() / 100 != 2) {
            throw new IllegalStateException("Login failed for " + username + ": " + response.statusCode());
        }
        refreshCsrf();
        return this;
    }

    private void refreshCsrf() throws Exception {
        JsonNode csrf = get("/auth/csrf");
        csrfHeader = csrf.get("headerName").asString();
        csrfToken = csrf.get("token").asString();
    }

    JsonNode seats(UUID occurrence) throws Exception {
        return get("/events/" + occurrence + "/seats");
    }

    /** POST /holds; PENDING owns nothing until Inventory decides. */
    JsonNode hold(UUID occurrence, List<UUID> seats, String key) throws Exception {
        return post("/holds", key, Map.of("occurrenceId", occurrence, "seatIds", seats));
    }

    JsonNode hold(UUID id) throws Exception {
        return get("/holds/" + id);
    }

    JsonNode checkout(UUID hold, String key) throws Exception {
        return post("/checkouts", key, Map.of("holdId", hold));
    }

    JsonNode checkout(UUID id) throws Exception {
        return get("/checkouts/" + id);
    }

    JsonNode cancel(UUID booking, String key) throws Exception {
        return post("/bookings/" + booking + "/cancellation", key, null);
    }

    JsonNode booking(UUID id) throws Exception {
        return get("/bookings/" + id);
    }

    private JsonNode get(String path) throws Exception {
        var response =
                http.send(
                        HttpRequest.newBuilder(URI.create(api + path)).timeout(Duration.ofSeconds(10)).GET().build(),
                        HttpResponse.BodyHandlers.ofString());
        return body(path, response);
    }

    private JsonNode post(String path, String key, Object body) throws Exception {
        var request =
                HttpRequest.newBuilder(URI.create(api + path))
                        .header(csrfHeader, csrfToken)
                        .header("Idempotency-Key", key)
                        .timeout(Duration.ofSeconds(15));
        if (body == null) {
            request.POST(HttpRequest.BodyPublishers.noBody());
        } else {
            request.header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)));
        }
        return body(path, http.send(request.build(), HttpResponse.BodyHandlers.ofString()));
    }

    private static JsonNode body(String path, HttpResponse<String> response) throws IOException {
        if (response.statusCode() / 100 != 2) {
            throw new ApiError(path, response.statusCode(), response.body());
        }
        return JSON.readTree(response.body());
    }

    /** A non-2xx answer: Booking was reachable and refused, unlike a connection failure. */
    static final class ApiError extends IOException {
        final int status;

        ApiError(String path, int status, String body) {
            super(path + " -> " + status + " " + body);
            this.status = status;
        }
    }
}
