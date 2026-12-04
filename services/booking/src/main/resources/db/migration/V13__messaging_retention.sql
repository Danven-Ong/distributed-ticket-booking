-- Bounded messaging history (forward-only). Receipts record their stream so cleanup can advance the stream's
-- pruned-through watermark; receipts written before this migration have no stream and are never pruned. Stream
-- positions are never deleted. Quarantine rows gain the Kafka key and an operator resolution.
--
-- Compatibility fence: from here on every receipt must carry its stream (NOT VALID keeps the legacy rows). A previous
-- service version cannot write one, so its transactions roll back and it retries until it is upgraded; rolling back
-- only the application does not restore processing. The ALTER waits for in-flight receipt writers, so legacy_through,
-- copied after it, covers every sequence that has a legacy receipt.
ALTER TABLE messaging.receipt ADD COLUMN producer TEXT, ADD COLUMN aggregate_id UUID, ADD COLUMN sequence BIGINT,
 ADD CONSTRAINT receipt_stream_complete
  CHECK ((producer IS NULL) = (aggregate_id IS NULL) AND (producer IS NULL) = (sequence IS NULL)),
 ADD CONSTRAINT receipt_stream_required CHECK (producer IS NOT NULL) NOT VALID;
CREATE INDEX receipt_prunable ON messaging.receipt(processed_at) WHERE producer IS NOT NULL;
CREATE INDEX receipt_stream_sequence ON messaging.receipt(producer,aggregate_id,sequence) WHERE producer IS NOT NULL;
ALTER TABLE messaging.stream_position ADD COLUMN receipts_pruned_through BIGINT NOT NULL DEFAULT 0,
 ADD COLUMN expired_duplicate_count BIGINT NOT NULL DEFAULT 0, ADD COLUMN last_expired_duplicate_at TIMESTAMPTZ,
 ADD COLUMN legacy_through BIGINT NOT NULL DEFAULT 0;
-- Sequences at or below the boundary have receipts without a stream, so a different message there is always a conflict.
UPDATE messaging.stream_position SET legacy_through=sequence;
CREATE INDEX outbox_published ON messaging.outbox(published_at) WHERE published_at IS NOT NULL;
ALTER TABLE messaging.quarantine ADD COLUMN record_key TEXT, ADD COLUMN resolved_at TIMESTAMPTZ,
 ADD COLUMN resolution VARCHAR(12) CHECK (resolution IN ('REPLAYED','REPROCESSED','DISCARDED')),
 ADD COLUMN resolution_note VARCHAR(200), ADD COLUMN replay_requested_at TIMESTAMPTZ, ADD COLUMN replay_error VARCHAR(200),
 ADD CONSTRAINT quarantine_resolution_complete CHECK ((resolved_at IS NULL) = (resolution IS NULL)),
 ADD CONSTRAINT quarantine_replay_unresolved CHECK (resolved_at IS NULL OR replay_requested_at IS NULL);
CREATE INDEX quarantine_resolved ON messaging.quarantine(resolved_at) WHERE resolved_at IS NOT NULL;
CREATE INDEX quarantine_replay ON messaging.quarantine(replay_requested_at) WHERE replay_requested_at IS NOT NULL;
