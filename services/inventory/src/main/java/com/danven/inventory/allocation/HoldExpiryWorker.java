package com.danven.inventory.allocation;

import com.danven.messaging.telemetry.MessageTracing;

import org.springframework.scheduling.annotation.*;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Cleanup is bounded and fenced; allocation correctness never depends on scheduler punctuality. */
@Component
@EnableScheduling
public class HoldExpiryWorker {
    private final HoldRepository holds;
    private final MessageTracing tracing;

    public HoldExpiryWorker(HoldRepository holds, MessageTracing tracing) {
        this.holds = holds;
        this.tracing = tracing;
    }

    @Scheduled(fixedDelayString = "${inventory.expiry-delay-ms:1000}")
    @Transactional(timeout = 10)
    public void tick() {
        if (!holds.active()) {
            return;
        }
        holds.limits();
        var expired = holds.expired();
        if (expired.isEmpty()) {
            return;
        }
        try (var run = tracing.workerRun("HoldExpiryWorker")) {
            run.begin();
            try {
                for (var id : expired) {
                    holds.lockMembership(id);
                    holds.release(id, holds.now());
                }
            } catch (RuntimeException failure) {
                run.failed(failure);
                throw failure;
            }
        }
    }
}
