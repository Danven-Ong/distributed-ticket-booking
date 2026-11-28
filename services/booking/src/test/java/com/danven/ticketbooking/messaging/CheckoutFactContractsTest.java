package com.danven.ticketbooking.messaging;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

import com.danven.messaging.MessageReceiptService;
import com.danven.messaging.OutboxService;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.ObjectMapper;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.UUID;

/** The Java fact records and the published v1 example stay byte-for-byte equivalent JSON. */
class CheckoutFactContractsTest {
    final ObjectMapper json = new ObjectMapper();

    @Test
    void exampleRoundTripsWithoutLoss() throws Exception {
        byte[] raw = Files.readAllBytes(Path.of("../../contracts/v1/checkout-fact.example.json"));
        var message = json.readValue(raw, CheckoutFactContracts.Message.class);
        assertThat(message.type()).isEqualTo("CheckoutFact");
        assertThat(json.readTree(json.writeValueAsBytes(message))).isEqualTo(json.readTree(raw));
    }

    @Test
    void stagedFactUsesCheckoutStreamKeyAndVersionDerivedIdentity() {
        var outbox = mock(OutboxService.class);
        var messages = new MessagingService(outbox, mock(MessageReceiptService.class), json);
        UUID checkout = UUID.randomUUID();
        when(outbox.nextSequence(CheckoutFactContracts.STREAM, checkout)).thenReturn(4L);
        var fact =
                new CheckoutFactContracts.CheckoutFact(
                        checkout, UUID.randomUUID(), 1, 500, "SGD", "OPEN", null, null, null, Instant.EPOCH);

        UUID id = messages.checkoutFact(checkout, Instant.EPOCH, () -> fact);

        assertThat(id).isEqualTo(UUID.nameUUIDFromBytes(("CheckoutFact:" + checkout + ":4").getBytes()));
        var body = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(outbox)
                .enqueue(
                        eq(id),
                        eq(CheckoutFactContracts.STREAM),
                        eq(checkout),
                        eq(4L),
                        eq(CheckoutFactContracts.TOPIC),
                        body.capture());
        var staged = json.readValue(body.getValue(), CheckoutFactContracts.Message.class);
        assertThat(staged.sequence()).isEqualTo(4);
        assertThat(staged.payload()).isEqualTo(fact);
        assertThat(staged.correlationId()).isEqualTo(checkout);
    }

    @Test
    void stateIsReadOnlyAfterTheSequenceLockIsTaken() {
        var outbox = mock(OutboxService.class);
        var messages = new MessagingService(outbox, mock(MessageReceiptService.class), json);
        UUID checkout = UUID.randomUUID();
        var order = inOrder(outbox);
        messages.checkoutFact(
                checkout,
                Instant.EPOCH,
                () -> {
                    order.verify(outbox).nextSequence(CheckoutFactContracts.STREAM, checkout);
                    return new CheckoutFactContracts.CheckoutFact(
                            checkout, UUID.randomUUID(), 1, 1, "SGD", "OPEN", null, null, null, Instant.EPOCH);
                });
    }
}
