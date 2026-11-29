-- The messaging schema every service creates in its own Flyway migrations; mirrored here for library tests only.
CREATE SCHEMA messaging;
CREATE TABLE messaging.receipt (
 message_id UUID PRIMARY KEY, body_hash TEXT NOT NULL,
 processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE messaging.stream_position (
 producer TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL DEFAULT 0,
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
CREATE TABLE messaging.outgoing_sequence (
 stream_type TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL,
 PRIMARY KEY(stream_type,aggregate_id)
);
CREATE TABLE messaging.quarantine (
 topic TEXT NOT NULL, partition_id INTEGER NOT NULL, offset_id BIGINT NOT NULL,
 raw_body BYTEA NOT NULL, reason VARCHAR(200) NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(topic,partition_id,offset_id)
);
