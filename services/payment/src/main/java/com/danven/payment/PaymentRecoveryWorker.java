package com.danven.payment;

import com.danven.messaging.MessageTracing;
import com.danven.payment.integrations.provider.ProviderClient;

import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.io.IOException;

/** Provider reconciliation survives payment-service restarts; it never reaches into booking. */
@Component
@ConditionalOnProperty(name = "payment.worker.enabled", havingValue = "true", matchIfMissing = true)
class PaymentRecoveryWorker {
    private static final Logger log = LoggerFactory.getLogger(PaymentRecoveryWorker.class);
    private final PaymentService payments;
    private final ProviderClient provider;
    private final MessageTracing tracing;

    PaymentRecoveryWorker(PaymentService payments, ProviderClient provider, MessageTracing tracing) {
        this.payments = payments;
        this.provider = provider;
        this.tracing = tracing;
    }

    @Scheduled(fixedDelayString = "${payment.poll-delay-ms:500}")
    public void tick() {
        try (var run = tracing.workerRun("PaymentRecoveryWorker")) {
            tick(run);
        }
    }

    private void tick(MessageTracing.WorkerRun run) {
        try {
            var claimed = payments.claim();
            if (!claimed.isEmpty()) {
                run.begin();
            }
            for (var id : claimed) {
                var work = payments.work(id);
                if (work.payment().actionRequired()
                        || !java.util.Set.of("PENDING", "REFUND_PENDING").contains(work.payment().status())) {
                    continue;
                }
                ProviderObservation result = null;
                try {
                    result = provider.reconcile(work);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (IOException | RuntimeException e) {
                    /* Unknown remains unresolved; persist a bounded diagnostic below. */
                }
                payments.apply(work, result);
                if (payments.work(id).payment().actionRequired()) {
                    log.error("Financial action required checkout={} payment={}", work.payment().checkoutId(), id);
                }
            }
        } catch (RuntimeException e) {
            run.failed(e);
            log.warn("Financial recovery tick failed: {}", e.getClass().getSimpleName());
        }
    }
}
