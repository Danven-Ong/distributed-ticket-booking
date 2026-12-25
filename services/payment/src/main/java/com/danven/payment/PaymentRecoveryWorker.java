package com.danven.payment;

import com.danven.messaging.telemetry.MessageTracing;
import com.danven.payment.integrations.provider.ProviderClient;

import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.scheduling.concurrent.ThreadPoolTaskScheduler;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.time.Duration;
import java.util.Set;

/**
 * Settles saved payments and refunds with the provider; they survive restarts because the work lives in the database.
 *
 * <p>{@code payment.workers} threads each take one due payment at a time, so that is also the most payments in progress
 * at the provider at once. A thread goes straight to the next payment while any is due, and rests for {@code
 * payment.poll-delay-ms} only when none is or after an error. The threads are separate from the shared scheduler, so a
 * slow provider never delays other background work.
 */
@Component
@ConditionalOnProperty(name = "payment.worker.enabled", havingValue = "true", matchIfMissing = true)
class PaymentRecoveryWorker implements SmartLifecycle {
    private static final Logger log = LoggerFactory.getLogger(PaymentRecoveryWorker.class);
    private final PaymentService payments;
    private final ProviderClient provider;
    private final MessageTracing tracing;
    private final int workers;
    private final Duration pollDelay;
    private ThreadPoolTaskScheduler threads;
    private volatile boolean running;

    /**
     * @param workers payments settled at once, 1 to 50
     * @param pollDelayMs rest between checks when nothing is due, or after an error
     */
    PaymentRecoveryWorker(
            PaymentService payments,
            ProviderClient provider,
            MessageTracing tracing,
            @Value("${payment.workers:5}") int workers,
            @Value("${payment.poll-delay-ms:500}") long pollDelayMs) {
        if (workers < 1 || workers > 50 || pollDelayMs < 1) {
            throw new IllegalArgumentException("payment.workers must be 1 to 50 and payment.poll-delay-ms positive");
        }
        this.payments = payments;
        this.provider = provider;
        this.tracing = tracing;
        this.workers = workers;
        this.pollDelay = Duration.ofMillis(pollDelayMs);
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        threads = new ThreadPoolTaskScheduler();
        threads.setPoolSize(workers);
        threads.setThreadNamePrefix("payment-recovery-");
        threads.setWaitForTasksToCompleteOnShutdown(true);
        threads.setAwaitTerminationSeconds(15);
        threads.initialize();
        for (int i = 0; i < workers; i++) {
            threads.scheduleWithFixedDelay(this::settleDuePayments, pollDelay);
        }
    }

    /** Takes no more payments and waits for the calls already open to be saved. */
    @Override
    public synchronized void stop() {
        if (running) {
            running = false;
            threads.shutdown();
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    private void settleDuePayments() {
        while (running && settleOne()) {
            // Straight to the next payment; the scheduler's delay is the rest.
        }
    }

    /**
     * @return true to look for another payment at once, false to rest first
     */
    private boolean settleOne() {
        try (var run = tracing.workerRun("PaymentRecoveryWorker")) {
            try {
                var claimed = payments.claim();
                if (claimed.isEmpty()) {
                    return false;
                }
                run.begin();
                var id = claimed.getFirst();
                var work = payments.work(id);
                if (work.payment().actionRequired()
                        || !Set.of("PENDING", "REFUND_PENDING").contains(work.payment().status())) {
                    return true;
                }
                ProviderObservation result = null;
                try {
                    result = provider.reconcile(work);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                } catch (IOException | RuntimeException e) {
                    /* Unknown remains unresolved; apply() saves a bounded diagnostic and a later retry time. */
                }
                payments.apply(work, result);
                if (payments.work(id).payment().actionRequired()) {
                    log.error("Financial action required checkout={} payment={}", work.payment().checkoutId(), id);
                }
                return true;
            } catch (RuntimeException e) {
                run.failed(e);
                log.warn("Financial recovery deferred: {}", e.getClass().getSimpleName());
                return false;
            }
        }
    }
}
