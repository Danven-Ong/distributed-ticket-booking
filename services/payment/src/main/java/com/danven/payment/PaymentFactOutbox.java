package com.danven.payment;

import com.danven.payment.messaging.MessagingService;
import com.danven.payment.messaging.PaymentFactContracts;

import org.springframework.stereotype.Component;

import java.util.UUID;

/**
 * Stages a {@code PaymentFact} in the outbox inside the caller's transaction when an attempt is created (version 0)
 * and on every stored version advance.
 * Facts are for independent projections (Reporting); Booking coordinates only from {@code payment.results.v1}.
 */
@Component
class PaymentFactOutbox {
    private final PaymentRepository repository;
    private final MessagingService messages;

    PaymentFactOutbox(PaymentRepository repository, MessagingService messages) {
        this.repository = repository;
        this.messages = messages;
    }

    /**
     * Call while the caller still holds the attempt's row lock from its insert or version update.
     *
     * @param client owning integration
     * @param payment attempt just created or whose stored version just advanced
     */
    void changed(String client, UUID payment) {
        messages.enqueueFact(repository.now(), fact(repository.find(client, payment).orElseThrow()));
    }

    /**
     * Maps the stored attempt to its cash-flow fact; the V3 backfill uses the same mapping.
     *
     * @param view current attempt
     * @return complete fact payload
     */
    static PaymentFactContracts.PaymentFact fact(PaymentView view) {
        boolean captured = PaymentFactContracts.CAPTURED.contains(view.status());
        return new PaymentFactContracts.PaymentFact(
                view.paymentId(),
                view.checkoutId(),
                view.previousPaymentId(),
                view.amountMinor(),
                view.currency(),
                view.status(),
                view.version(),
                captured ? view.amountMinor() : 0,
                "REFUNDED".equals(view.status()) ? view.amountMinor() : 0,
                view.refundId());
    }
}
