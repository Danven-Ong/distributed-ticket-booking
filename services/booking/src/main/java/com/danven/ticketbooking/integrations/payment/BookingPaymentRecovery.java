package com.danven.ticketbooking.integrations.payment;

import com.danven.ticketbooking.booking.CheckoutService;

import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.*;

import java.io.IOException;
import java.util.*;

/** Booking's durable handoff/status coordinator. Provider recovery belongs exclusively to payment. */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "payment.worker.enabled", havingValue = "true", matchIfMissing = true)
public class BookingPaymentRecovery {
    private static final Logger log = LoggerFactory.getLogger(BookingPaymentRecovery.class);
    private final CheckoutService checkouts;
    private final PaymentServiceClient payments;

    public BookingPaymentRecovery(CheckoutService checkouts, PaymentServiceClient payments) {
        this.checkouts = checkouts;
        this.payments = payments;
    }

    @Scheduled(fixedDelayString = "${payment.poll-delay-ms:500}")
    public void tick() {
        try {
            for (UUID id : checkouts.claim()) {
                process(id);
            }
        } catch (RuntimeException e) {
            log.warn("Booking payment recovery failed: {}", e.getClass().getSimpleName());
        }
    }

    /**
     * @param id leased durable booking request
     */
    public void process(UUID id) {
        var work = checkouts.work(id);
        if (work.attention() || Set.of("DONE", "INVENTORY").contains(work.phase())) {
            return;
        }
        PaymentServiceClient.Observation observation = null;
        try {
            observation = payments.reconcile(work);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        } catch (IOException | RuntimeException e) {
            /* Preserve uncertainty and the same command ID. */
        }
        checkouts.apply(
                work,
                observation == null ? null : observation.result(),
                observation != null && observation.deadlineRejected());
        if (checkouts.work(id).attention()) {
            log.error("Booking action required checkout={} request={} payment={}", work.checkout(), id, work.payment());
        }
    }
}
