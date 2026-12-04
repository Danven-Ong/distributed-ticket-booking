-- Bounded messaging history (forward-only). Reporting has only outbox and quarantine: published diagnostics are
-- pruned; quarantine rows gain the Kafka key and an operator resolution and are kept, because fact topics retain
-- every record and a rebuild would otherwise re-quarantine a pruned poison fact as new.
CREATE INDEX outbox_published ON messaging.outbox(published_at) WHERE published_at IS NOT NULL;
ALTER TABLE messaging.quarantine ADD COLUMN record_key TEXT, ADD COLUMN resolved_at TIMESTAMPTZ,
 ADD COLUMN resolution VARCHAR(12) CHECK (resolution IN ('REPLAYED','REPROCESSED','DISCARDED')),
 ADD COLUMN resolution_note VARCHAR(200), ADD COLUMN replay_requested_at TIMESTAMPTZ, ADD COLUMN replay_error VARCHAR(200),
 ADD CONSTRAINT quarantine_resolution_complete CHECK ((resolved_at IS NULL) = (resolution IS NULL)),
 ADD CONSTRAINT quarantine_replay_unresolved CHECK (resolved_at IS NULL OR replay_requested_at IS NULL);
CREATE INDEX quarantine_resolved ON messaging.quarantine(resolved_at) WHERE resolved_at IS NOT NULL;
CREATE INDEX quarantine_replay ON messaging.quarantine(replay_requested_at) WHERE replay_requested_at IS NOT NULL;
