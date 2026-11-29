package com.danven.messaging;

import java.util.Map;

/**
 * A service's transactional outbox as seen by the shared relay and diagnostics. Each service implements it over its
 * own database; the library never reads another service's tables.
 */
public interface OutboxStore {
    /**
     * @return one eligible message under a fresh expiring, fenced lease, or null when nothing is ready
     */
    OutboxDelivery claim();

    /**
     * @param work successfully sent claim; a replaced lease cannot acknowledge delivery
     */
    void published(OutboxDelivery work);

    /**
     * @param work failed claim; keep its identity and bytes and defer the retry
     */
    void failed(OutboxDelivery work);

    /**
     * @return bounded diagnostic counts with keys pending_count, oldest_age_seconds and quarantine_count
     */
    Map<String, Object> diagnostics();
}
