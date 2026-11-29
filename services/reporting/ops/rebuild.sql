-- Offline rebuild, step 4 of scripts/reporting-rebuild.ps1: run only while Reporting is stopped and after its group
-- has been reset to the earliest offsets. One transaction: empty both projections, reset per-source stamps,
-- counters and lag samples, and mark REBUILDING until the restarted projector catches up on both sources.
-- Quarantine, its diagnostic outbox and outgoing sequences are kept.
BEGIN;
TRUNCATE reporting.checkout_projection, reporting.payment_projection;
UPDATE reporting.source_status SET last_applied_at=NULL, last_processed_at=NULL, last_fact_occurred_at=NULL,
 applied_count=0, duplicate_count=0, stale_count=0, lag_records=NULL, lag_sampled_at=NULL, caught_up_at=NULL,
 rebuild_started_at=clock_timestamp();
COMMIT;
