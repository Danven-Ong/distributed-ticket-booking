package com.danven.ticketbooking.booking;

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

    public InventoryReconciliationWorker(InventoryWorkflowService service) {
        this.service = service;
    }

    @Scheduled(fixedDelayString = "${inventory.reconcile-delay-ms:1000}")
    public void tick() {
        try {
            service.reconcile();
        } catch (RuntimeException e) {
            log.warn("Inventory reconciliation deferred: {}", e.getClass().getSimpleName());
        }
    }
}
