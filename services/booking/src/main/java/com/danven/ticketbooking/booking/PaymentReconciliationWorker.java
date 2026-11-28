package com.danven.ticketbooking.booking;

import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.*;
import org.springframework.stereotype.Component;

/** Requests authoritative Payment status for aged work; silence is never translated into financial failure. */
@Component
@EnableScheduling
@ConditionalOnProperty(name = "payment.worker.enabled", havingValue = "true", matchIfMissing = true)
public class PaymentReconciliationWorker {
    private static final Logger log = LoggerFactory.getLogger(PaymentReconciliationWorker.class);
    private final PaymentWorkflowService service;

    /**
     * @param service Booking financial workflow
     */
    public PaymentReconciliationWorker(PaymentWorkflowService service) {
        this.service = service;
    }

    /** Runs one bounded reconciliation pass; failures defer to the next tick. */
    @Scheduled(fixedDelayString = "${payment.reconcile-delay-ms:1000}")
    public void tick() {
        try {
            service.reconcile();
        } catch (RuntimeException e) {
            log.warn("Payment reconciliation deferred: {}", e.getClass().getSimpleName());
        }
    }
}
