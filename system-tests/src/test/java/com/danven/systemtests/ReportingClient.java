package com.danven.systemtests;

import tools.jackson.databind.JsonNode;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

/** Reporting's token-protected occurrence report, mapped to the same totals the database oracle computes. */
final class ReportingClient {
    private final String base;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    ReportingClient(String base) {
        this.base = base;
    }

    JsonNode report(UUID occurrence) throws Exception {
        var response =
                http.send(
                        HttpRequest.newBuilder(URI.create(base + "/api/v1/reports/occurrences/" + occurrence))
                                .header("Authorization", "Bearer " + ServiceStack.REPORTING_READ_TOKEN)
                                .timeout(Duration.ofSeconds(5))
                                .build(),
                        HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new IllegalStateException("Report " + occurrence + ": " + response.statusCode() + " " + response.body());
        }
        return CustomerClient.JSON.readTree(response.body());
    }

    DatabaseOracle.Totals totals(UUID occurrence) throws Exception {
        JsonNode o = report(occurrence).get("occurrence");
        return new DatabaseOracle.Totals(
                o.get("confirmedBookings").asLong(),
                o.get("confirmedSeats").asLong(),
                o.get("cancelledBookings").asLong(),
                o.get("capturedMinor").asLong(),
                o.get("refundedMinor").asLong());
    }

    /** @return FRESH, STALE or REBUILDING */
    String freshness(UUID occurrence) throws Exception {
        return report(occurrence).get("freshness").get("status").asString();
    }
}
