package com.danven.ticketbooking.messaging;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.OutboxService;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;

/** Envelope validation rejects malformed input as Invalid (quarantine), never as an unexpected runtime failure (retry). */
class MessagingServiceValidationTest {
    final OutboxService outbox = mock(OutboxService.class);
    final MessageReceiptService receipts = mock(MessageReceiptService.class);
    final ObjectMapper json = new ObjectMapper();
    final MessagingService messages = new MessagingService(outbox, receipts, json);

    @Test
    void missingAggregateTypeIsInvalidBeforeAnyDatabaseWork() {
        UUID id = UUID.randomUUID(), aggregate = UUID.randomUUID();
        var message =
                new Message(
                        id,
                        id,
                        "CatalogPublished",
                        1,
                        "fixture",
                        null,
                        aggregate,
                        1,
                        id,
                        id,
                        Instant.now(),
                        new Payload(1, "1".repeat(64), null, "ACCEPTED", null));
        assertThatThrownBy(
                        () ->
                                messages.receive(
                                        json.writeValueAsBytes(message),
                                        aggregate.toString(),
                                        "fixture",
                                        m -> {
                                            throw new AssertionError("effect must not run");
                                        }))
                .isInstanceOf(Invalid.class)
                .hasMessageContaining("envelope");
        verifyNoInteractions(outbox, receipts);
    }
}
