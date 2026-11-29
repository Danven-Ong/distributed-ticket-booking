package com.danven.ticketbooking.booking;

import static com.danven.ticketbooking.messaging.MessageContracts.*;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

import com.danven.ticketbooking.messaging.MessagingService;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.*;
import java.util.stream.Stream;

/**
 * An accepted CreateHold result with a missing nested field is malformed content: it must raise Invalid
 * (quarantine) before any projection or outcome write, never an NPE that retries the partition forever.
 */
class InventoryWorkflowServiceValidationTest {
    static final UUID OWNER = UUID.randomUUID(), HOLD = UUID.randomUUID(), OCCURRENCE = UUID.randomUUID();
    static final UUID SEAT_A = UUID.randomUUID(), SEAT_B = UUID.randomUUID();
    static final List<UUID> SEATS = List.of(SEAT_A, SEAT_B);
    static final String HASH = "a".repeat(64);
    static final long VERSION = 1;
    static final Instant REQUESTED = Instant.parse("2026-11-27T10:00:00Z");
    static final Instant CREATED = REQUESTED.plusSeconds(1), EXPIRES = CREATED.plusSeconds(297);

    final InventoryWorkflowRepository operations = mock(InventoryWorkflowRepository.class);
    final MessagingService messages = mock(MessagingService.class);
    final HoldRepository holds = mock(HoldRepository.class);
    final CheckoutRepository checkouts = mock(CheckoutRepository.class);
    final CancellationRepository cancellations = mock(CancellationRepository.class);
    final InventoryWorkflowService service =
            new InventoryWorkflowService(
                    operations,
                    messages,
                    holds,
                    checkouts,
                    cancellations,
                    mock(PaymentCommandOutbox.class),
                    mock(CheckoutFactOutbox.class),
                    new ObjectMapper());

    /** Stored CreateHold intent; the result below matches its routing, Catalog binding and command exactly. */
    static final Allocation COMMAND =
            new Allocation(OWNER, OCCURRENCE, HOLD, null, null, null, SEATS, REQUESTED, null, null, null, null);

    static final InventoryWorkflowRepository.Operation PENDING =
            new InventoryWorkflowRepository.Operation(
                    HOLD, OWNER, "CreateHold", "key-1", "hold", HOLD, VERSION, HASH, COMMAND, "PENDING", null, null, 0);

    static HoldView view(
            UUID id,
            UUID owner,
            UUID occurrence,
            List<UUID> seats,
            Instant created,
            Instant expires,
            String hash) {
        return new HoldView(
                id,
                owner,
                occurrence,
                seats,
                "ACTIVE",
                created,
                expires,
                VERSION,
                hash,
                List.of(new Price(SEAT_A, 1000), new Price(SEAT_B, 1000)),
                CREATED);
    }

    static HoldView valid() {
        return view(HOLD, OWNER, OCCURRENCE, SEATS, CREATED, EXPIRES, HASH);
    }

    static Message result(HoldView hold) {
        var allocation =
                new Allocation(
                        OWNER, OCCURRENCE, HOLD, null, null, null, SEATS, REQUESTED, null, null, hold, CREATED);
        return new Message(
                UUID.randomUUID(),
                HOLD,
                "InventoryOperationResult",
                1,
                "inventory",
                "hold",
                HOLD,
                1,
                HOLD,
                HOLD,
                CREATED,
                new Payload(VERSION, HASH, null, "ACCEPTED", null, allocation));
    }

    static Stream<Arguments> malformedHolds() {
        return Stream.of(
                Arguments.of("hold", null),
                Arguments.of("id", view(null, OWNER, OCCURRENCE, SEATS, CREATED, EXPIRES, HASH)),
                Arguments.of("ownerId", view(HOLD, null, OCCURRENCE, SEATS, CREATED, EXPIRES, HASH)),
                Arguments.of("occurrenceId", view(HOLD, OWNER, null, SEATS, CREATED, EXPIRES, HASH)),
                Arguments.of("contentHash", view(HOLD, OWNER, OCCURRENCE, SEATS, CREATED, EXPIRES, null)),
                Arguments.of("createdAt", view(HOLD, OWNER, OCCURRENCE, SEATS, null, EXPIRES, HASH)),
                Arguments.of("expiresAt", view(HOLD, OWNER, OCCURRENCE, SEATS, CREATED, null, HASH)),
                Arguments.of("seatIds null", view(HOLD, OWNER, OCCURRENCE, null, CREATED, EXPIRES, HASH)),
                Arguments.of("seatIds empty", view(HOLD, OWNER, OCCURRENCE, List.of(), CREATED, EXPIRES, HASH)),
                Arguments.of(
                        "seatIds null element",
                        view(HOLD, OWNER, OCCURRENCE, Arrays.asList(SEAT_A, null), CREATED, EXPIRES, HASH)));
    }

    void pending() {
        when(operations.get(HOLD, false)).thenReturn(Optional.of(PENDING));
        when(operations.get(HOLD, true)).thenReturn(Optional.of(PENDING));
    }

    @ParameterizedTest(name = "missing {0}")
    @MethodSource("malformedHolds")
    void missingAcceptedHoldFieldIsInvalidWithoutSideEffects(String field, HoldView hold) {
        pending();
        assertThatThrownBy(() -> service.apply(result(hold)))
                .isInstanceOf(Invalid.class)
                .hasMessage("Accepted hold is missing required fields");
        verifyNoInteractions(holds, messages, checkouts, cancellations);
        verify(operations, never()).outcome(any(), any());
    }

    @Test
    void validAcceptedHoldIsProjectedAndItsOutcomeRecorded() {
        pending();
        var message = result(valid());
        service.apply(message);
        verify(holds).project(valid(), "key-1");
        verify(operations).outcome(HOLD, message.payload());
        verifyNoInteractions(messages, checkouts, cancellations);
    }
}
