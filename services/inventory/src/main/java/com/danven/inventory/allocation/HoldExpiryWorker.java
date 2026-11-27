package com.danven.inventory.allocation;

import org.springframework.scheduling.annotation.*;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/** Cleanup is bounded and fenced; allocation correctness never depends on scheduler punctuality. */
@Component
@EnableScheduling
public class HoldExpiryWorker {
    private final HoldRepository holds;

    public HoldExpiryWorker(HoldRepository holds) {
        this.holds = holds;
    }

    @Scheduled(fixedDelayString = "${inventory.expiry-delay-ms:1000}")
    @Transactional(timeout = 10)
    public void tick() {
        if (!holds.active()) {
            return;
        }
        holds.limits();
        for (var id : holds.expired()) {
            holds.lockMembership(id);
            holds.release(id, holds.now());
        }
    }
}
