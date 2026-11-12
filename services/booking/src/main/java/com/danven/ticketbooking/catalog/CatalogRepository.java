package com.danven.ticketbooking.catalog;

import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** Catalog reads using bound SQL parameters; no live seat ownership checks or allocation locks. */
@Repository
class CatalogRepository {
    private static final RowMapper<EventResponse> EVENT_MAPPER =
            (rs, row) ->
                    new EventResponse(
                            rs.getObject("id", UUID.class),
                            rs.getString("title"),
                            rs.getString("venue"),
                            rs.getObject("starts_at", OffsetDateTime.class).toInstant(),
                            rs.getString("currency"));

    private final JdbcClient jdbc;

    CatalogRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    /** Uses ID as a tie-breaker so equal start times have deterministic pagination order. */
    List<EventResponse> findEvents(int limit, int offset) {
        return jdbc.sql(
                        """
                SELECT id, title, venue, starts_at, currency
                FROM catalog.event_occurrence
                ORDER BY starts_at, id LIMIT :limit OFFSET :offset
                """)
                .param("limit", limit)
                .param("offset", offset)
                .query(EVENT_MAPPER)
                .list();
    }

    /** Returns empty for an unknown occurrence; the HTTP layer chooses the resulting status code. */
    Optional<EventResponse> findEvent(UUID id) {
        return jdbc.sql(
                        """
                SELECT id, title, venue, starts_at, currency
                FROM catalog.event_occurrence WHERE id = :id
                """)
                .param("id", id)
                .query(EVENT_MAPPER)
                .optional();
    }

    /** Returns definitions in label order. The caller distinguishes a missing event from an empty layout. */
    List<SeatResponse> findSeats(UUID occurrenceId) {
        return jdbc.sql(
                        """
                SELECT id, label, price_minor FROM catalog.seat
                WHERE occurrence_id = :id ORDER BY label, id
                """)
                .param("id", occurrenceId)
                .query(
                        (rs, row) ->
                                new SeatResponse(
                                        rs.getObject("id", UUID.class),
                                        rs.getString("label"),
                                        rs.getLong("price_minor")))
                .list();
    }
}
