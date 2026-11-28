package com.danven.ticketbooking.booking;

import com.danven.ticketbooking.messaging.MessagingService;
import com.danven.ticketbooking.messaging.PaymentMessageContracts.Payload;
import com.danven.ticketbooking.messaging.PaymentMessageContracts.Purchase;

import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Stages Booking's Payment commands in the outbox inside the caller's business transaction. Operation IDs are the
 * existing Booking command IDs (payment request ID, refund command ID), so retries and migrated HTTP-era work converge
 * on the same Payment attempt or refund instead of creating new financial effects.
 */
@Component
class PaymentCommandOutbox {
    private final CheckoutRepository checkouts;
    private final HoldRepository holds;
    private final MessagingService messages;

    PaymentCommandOutbox(CheckoutRepository checkouts, HoldRepository holds, MessagingService messages) {
        this.checkouts = checkouts;
        this.holds = holds;
        this.messages = messages;
    }

    /**
     * Queues RequestPayment with the saved purchase terms and optional confirmed-declined predecessor.
     *
     * @param request payment request; its ID is the Payment operation ID
     */
    void requestPayment(UUID request) {
        var r = checkouts.request(null, request).orElseThrow();
        var row = checkouts.row(r.checkout(), null, false).orElseThrow();
        var purchase = new Purchase(row.amount(), row.currency(), row.deadline(), r.previous());
        messages.paymentCommand(
                "RequestPayment",
                request,
                row.id(),
                holds.now(),
                new Payload(row.id(), purchase, null, null, null, null, null, null, null));
        checkouts.paymentSent(request);
    }

    /**
     * Records Booking's refund decision and queues its RequestRefund atomically with the caller's state change.
     *
     * @param request current payment request whose captured payment is owed back
     */
    void startRefund(UUID request) {
        checkouts.refund(request);
        requestRefund(request);
    }

    /**
     * Queues RequestRefund for the request's saved refund command ID.
     *
     * @param request payment request in the REFUND phase
     */
    void requestRefund(UUID request) {
        var r = checkouts.request(null, request).orElseThrow();
        messages.paymentCommand(
                "RequestRefund",
                r.refundCommand(),
                r.checkout(),
                holds.now(),
                new Payload(r.checkout(), null, r.payment(), null, null, null, null, null, null));
        checkouts.refundSent(request);
    }

    /**
     * Queues a read-only status query for the request's current operation: the refund command while refunding,
     * otherwise the payment request itself.
     *
     * @param request aged payment request
     */
    void queryStatus(UUID request) {
        var r = checkouts.request(null, request).orElseThrow();
        UUID target = r.phase().equals("REFUND") ? r.refundCommand() : request;
        messages.paymentCommand(
                "GetPaymentOperationStatus",
                UUID.randomUUID(),
                r.checkout(),
                holds.now(),
                new Payload(r.checkout(), null, null, target, null, null, null, null, null));
    }
}
