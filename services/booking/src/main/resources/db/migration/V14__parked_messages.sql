-- Per-stream parking (forward-only). A message whose predecessor is missing is copied here, so its Kafka offset can
-- advance and unrelated aggregates on the same partition keep flowing; later messages of that stream park behind it.
-- Parked messages hold no receipt: it is written when the message is applied in sequence order. Waiting rows are never
-- pruned; resolved rows follow the resolved-quarantine window. Previous binaries ignore this table.
CREATE TABLE messaging.parked_message (
 message_id UUID PRIMARY KEY, body_hash TEXT NOT NULL,
 producer TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL CHECK (sequence>0),
 topic TEXT NOT NULL, partition_id INTEGER NOT NULL, offset_id BIGINT NOT NULL, record_key TEXT,
 raw_body BYTEA NOT NULL, parked_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 state VARCHAR(12) NOT NULL DEFAULT 'PARKED' CHECK (state IN ('PARKED','APPLIED','QUARANTINED','DISCARDED')),
 resolved_at TIMESTAMPTZ, resolution_note VARCHAR(200), last_error VARCHAR(200),
 CONSTRAINT parked_resolution_complete CHECK ((state='PARKED') = (resolved_at IS NULL))
);
CREATE INDEX parked_waiting ON messaging.parked_message(producer,aggregate_id,sequence) WHERE state='PARKED';
CREATE INDEX parked_resolved ON messaging.parked_message(resolved_at) WHERE resolved_at IS NOT NULL;
