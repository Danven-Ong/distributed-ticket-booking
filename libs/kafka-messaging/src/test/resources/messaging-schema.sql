-- The messaging schema every service creates in its own Flyway migrations; mirrored here for library tests only.
CREATE SCHEMA messaging;
CREATE TABLE messaging.receipt (
 message_id UUID PRIMARY KEY, body_hash TEXT NOT NULL,
 processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 producer TEXT, aggregate_id UUID, sequence BIGINT,
 CHECK ((producer IS NULL) = (aggregate_id IS NULL) AND (producer IS NULL) = (sequence IS NULL))
);
-- Upgraded databases keep legacy rows without a stream identity (NOT VALID) but refuse new ones.
ALTER TABLE messaging.receipt ADD CONSTRAINT receipt_stream_required CHECK (producer IS NOT NULL) NOT VALID;
CREATE INDEX receipt_prunable ON messaging.receipt(processed_at) WHERE producer IS NOT NULL;
CREATE INDEX receipt_stream_sequence ON messaging.receipt(producer,aggregate_id,sequence) WHERE producer IS NOT NULL;
CREATE TABLE messaging.stream_position (
 producer TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL DEFAULT 0,
 receipts_pruned_through BIGINT NOT NULL DEFAULT 0, expired_duplicate_count BIGINT NOT NULL DEFAULT 0,
 last_expired_duplicate_at TIMESTAMPTZ, legacy_through BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(producer,aggregate_id)
);
CREATE TABLE messaging.outbox (
 id UUID PRIMARY KEY, stream_type TEXT NOT NULL, aggregate_id UUID NOT NULL,
 sequence BIGINT NOT NULL CHECK(sequence>0), topic TEXT NOT NULL, body TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 lease_id UUID, lease_until TIMESTAMPTZ, published_at TIMESTAMPTZ,
 UNIQUE(stream_type,aggregate_id,sequence)
);
CREATE INDEX outbox_pending ON messaging.outbox(created_at) WHERE published_at IS NULL;
CREATE INDEX outbox_published ON messaging.outbox(published_at) WHERE published_at IS NOT NULL;
CREATE TABLE messaging.outgoing_sequence (
 stream_type TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL,
 PRIMARY KEY(stream_type,aggregate_id)
);
CREATE TABLE messaging.quarantine (
 topic TEXT NOT NULL, partition_id INTEGER NOT NULL, offset_id BIGINT NOT NULL,
 raw_body BYTEA NOT NULL, reason VARCHAR(200) NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 record_key TEXT, resolved_at TIMESTAMPTZ,
 resolution VARCHAR(12) CHECK (resolution IN ('REPLAYED','REPROCESSED','DISCARDED')),
 resolution_note VARCHAR(200), replay_requested_at TIMESTAMPTZ, replay_error VARCHAR(200),
 CHECK ((resolved_at IS NULL) = (resolution IS NULL)),
 CHECK (resolved_at IS NULL OR replay_requested_at IS NULL),
 PRIMARY KEY(topic,partition_id,offset_id)
);

-- Per-stream parking (V14/V4/V5 in the services).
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

-- Consumer start records (V15/V5/V6/V3 in the services).
CREATE TABLE messaging.consumer_start (
 group_id TEXT NOT NULL, topic TEXT NOT NULL, partition_id INTEGER NOT NULL CHECK (partition_id>=0),
 initial_offset BIGINT NOT NULL CHECK (initial_offset>=0), adopted BOOLEAN NOT NULL,
 recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(group_id,topic,partition_id)
);

-- Acknowledged lost sequences (V16/V6/V7 in the services).
CREATE TABLE messaging.lost_sequence (
 producer TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL CHECK (sequence>0),
 topic TEXT NOT NULL, note VARCHAR(200) NOT NULL CHECK (length(note)>0),
 requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), acknowledged_at TIMESTAMPTZ, refusal VARCHAR(200),
 PRIMARY KEY(producer,aggregate_id,sequence),
 CONSTRAINT lost_sequence_one_outcome CHECK (acknowledged_at IS NULL OR refusal IS NULL)
);
CREATE INDEX lost_sequence_pending ON messaging.lost_sequence(requested_at) WHERE acknowledged_at IS NULL AND refusal IS NULL;
ALTER TABLE messaging.outbox ADD COLUMN trace_parent VARCHAR(55);
ALTER TABLE messaging.quarantine ADD COLUMN trace_parent VARCHAR(55);
ALTER TABLE messaging.parked_message ADD COLUMN trace_parent VARCHAR(55);
