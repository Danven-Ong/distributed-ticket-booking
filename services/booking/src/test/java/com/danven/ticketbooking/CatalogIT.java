package com.danven.ticketbooking;

import static org.assertj.core.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.UUID;

@ActiveProfiles("demo")
@Import(TestcontainersConfiguration.class)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class CatalogIT {
    private static final String EVENT_ID = "00000000-0000-0000-0000-000000000001";
    private static final String EVENTS = "/api/v1/events";
    @LocalServerPort int port;
    @Autowired JdbcTemplate jdbc;
    @Autowired ObjectMapper json;

    @Test
    void listsAndRetrievesSeededEventWithCorrectTimeAndMoney() throws Exception {
        var list = get(EVENTS + "?limit=1&offset=0");
        assertThat(list.statusCode()).isEqualTo(200);
        var events = json.readTree(list.body());
        assertThat(events.size()).isEqualTo(1);
        assertThat(events.get(0).get("id").asText()).isEqualTo(EVENT_ID);
        assertThat(json.readTree(get(EVENTS + "?offset=1").body()).size()).isZero();

        var response = get(EVENTS + "/" + EVENT_ID);
        assertThat(response.statusCode()).isEqualTo(200);
        var event = json.readTree(response.body());
        assertThat(event.get("title").asText()).isEqualTo("Demo Concert");
        assertThat(event.get("currency").asText()).isEqualTo("SGD");
        assertThat(Instant.parse(event.get("startsAt").asText())).isEqualTo(Instant.parse("2027-12-20T11:00:00Z"));

        var seatsResponse = get(EVENTS + "/" + EVENT_ID + "/seats");
        assertThat(seatsResponse.statusCode()).isEqualTo(200);
        var seats = json.readTree(seatsResponse.body());
        assertThat(seats.size()).isEqualTo(6);
        for (int i = 0; i < seats.size(); i++) {
            assertThat(seats.get(i).get("label").asText()).isEqualTo("A" + (i + 1));
            assertThat(seats.get(i).get("priceMinor").asLong()).isEqualTo(10000);
            assertThatCode(() -> UUID.fromString(seats.get(0).get("id").asText())).doesNotThrowAnyException();
            assertThat(seats.get(i).has("available")).isFalse();
        }
        assertThat(seatsResponse.headers().firstValue("X-Request-ID")).isPresent();
    }

    @Test
    void rejectsInvalidIdsAndPaginationWithProblemDetails() throws Exception {
        for (String path :
                new String[] {
                    EVENTS + "/invalid",
                    EVENTS + "/invalid/seats",
                    EVENTS + "?limit=0",
                    EVENTS + "?limit=101",
                    EVENTS + "?offset=-1",
                    EVENTS + "?offset=10001",
                    EVENTS + "?limit=abc"
                }) {
            var response = get(path);
            assertThat(response.statusCode()).as(path).isEqualTo(400);
            assertThat(response.headers().firstValue("Content-Type").orElse("")).startsWith("application/problem+json");
            assertThat(json.readTree(response.body()).get("status").asInt()).isEqualTo(400);
        }
    }

    @Test
    void unknownEventReturns404ForBothDetailsAndSeats() throws Exception {
        String missing = EVENTS + "/" + UUID.randomUUID();
        for (String path : new String[] {missing, missing + "/seats"}) {
            var response = get(path);
            assertThat(response.statusCode()).isEqualTo(404);
            JsonNode problem = json.readTree(response.body());
            assertThat(problem.get("status").asInt()).isEqualTo(404);
            assertThat(problem.get("detail").asText()).isEqualTo("Event occurrence not found");
        }
    }

    @Test
    void existingEventWithoutSeatsReturnsAnEmptyList() throws Exception {
        UUID event = createEvent();
        try {
            var response = get(EVENTS + "/" + event + "/seats");
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(json.readTree(response.body()).size()).isZero();
        } finally {
            jdbc.update("DELETE FROM catalog.event_occurrence WHERE id = ?", event);
        }
    }

    @Test
    void enforcesSeatConstraintsWithoutMakingLabelsGloballyUnique() {
        UUID event = createEvent();
        try {
            insertSeat(event, "A1", 10000); // Same label in another performance is valid.
            assertThatThrownBy(() -> insertSeat(UUID.fromString(EVENT_ID), "A1", 10000))
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> insertSeat(event, "A2", -1)).isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> insertSeat(UUID.randomUUID(), "A1", 10000))
                    .isInstanceOf(DataIntegrityViolationException.class);
            assertThatThrownBy(() -> insertSeat(event, " ", 10000)).isInstanceOf(DataIntegrityViolationException.class);
        } finally {
            jdbc.update("DELETE FROM catalog.seat WHERE occurrence_id = ?", event);
            jdbc.update("DELETE FROM catalog.event_occurrence WHERE id = ?", event);
        }
    }

    private UUID createEvent() {
        UUID id = UUID.randomUUID();
        jdbc.update(
                """
                INSERT INTO catalog.event_occurrence (id, title, venue, starts_at, currency)
                VALUES (?, 'Other performance', 'Other hall', '2028-01-01T12:00:00Z', 'SGD')
                """,
                id);
        return id;
    }

    private void insertSeat(UUID event, String label, long price) {
        jdbc.update(
                """
                INSERT INTO catalog.seat (occurrence_id, id, label, price_minor) VALUES (?, ?, ?, ?)
                """,
                event,
                UUID.randomUUID(),
                label,
                price);
    }

    private HttpResponse<String> get(String path) throws Exception {
        try (var client = HttpClient.newHttpClient()) {
            return client.send(
                    HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
        }
    }
}
