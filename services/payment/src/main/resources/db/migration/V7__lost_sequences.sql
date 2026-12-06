-- Acknowledged lost stream sequences (forward-only). A message Kafka deleted before this consumer read it leaves a gap
-- no replay can fill. An operator who has shown the original no longer exists files a request here; the service decides
-- it under the stream lock and, if every guard passes, moves the stream past that one sequence so the parked messages
-- behind it drain. A copy of an acknowledged sequence arriving later is quarantined, never applied or skipped. Rows are
-- the audit record and are never pruned. Previous binaries ignore this table.
CREATE TABLE messaging.lost_sequence (
 producer TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL CHECK (sequence>0),
 topic TEXT NOT NULL, note VARCHAR(200) NOT NULL CHECK (length(note)>0),
 requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), acknowledged_at TIMESTAMPTZ, refusal VARCHAR(200),
 PRIMARY KEY(producer,aggregate_id,sequence),
 CONSTRAINT lost_sequence_one_outcome CHECK (acknowledged_at IS NULL OR refusal IS NULL)
);
CREATE INDEX lost_sequence_pending ON messaging.lost_sequence(requested_at) WHERE acknowledged_at IS NULL AND refusal IS NULL;
