package com.danven.ticketbooking.booking;

import com.danven.messaging.telemetry.MessageTracing;

import org.slf4j.*;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.*;
import org.springframework.stereotype.Component;

/** Requests authoritative outcomes for aged work; silence is never translated into financial failure. */
@Component
@EnableScheduling
@ConditionalOnProperty(name = "inventory.worker.enabled", havingValue = "true", matchIfMissing = true)
public class InventoryReconciliationWorker {
    private static final Logger log = LoggerFactory.getLogger(InventoryReconciliationWorker.class);
    private final InventoryWorkflowService service;
    private final MessageTracing tracing;

    public InventoryReconciliationWorker(InventoryWorkflowService service, MessageTracing tracing) {
        this.service = service;
        this.tracing = tracing;
    }

    @Scheduled(fixedDelayString = "${inventory.reconcile-delay-ms:1000}")
    public void tick() {
        try (var run = tracing.workerRun("InventoryReconciliationWorker")) {
            try {
                service.reconcile(run::begin);
            } catch (RuntimeException e) {
                run.failed(e);
                log.warn("Inventory reconciliation deferred: {}", e.getClass().getSimpleName());
            }
        }
    }
}
