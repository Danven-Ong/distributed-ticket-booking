CREATE SCHEMA messaging;
CREATE TABLE messaging.outbox (
 id UUID PRIMARY KEY, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL CHECK(sequence>0),
 topic TEXT NOT NULL, body TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 lease_id UUID, lease_until TIMESTAMPTZ, published_at TIMESTAMPTZ,
 UNIQUE(aggregate_id,sequence)
);
CREATE INDEX outbox_pending ON messaging.outbox(created_at) WHERE published_at IS NULL;
CREATE TABLE messaging.receipt (
 message_id UUID PRIMARY KEY, body_hash TEXT NOT NULL,
 processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE messaging.stream_position (
 producer TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL DEFAULT 0,
 PRIMARY KEY(producer,aggregate_id)
);
CREATE TABLE messaging.quarantine (
 topic TEXT NOT NULL, partition_id INTEGER NOT NULL, offset_id BIGINT NOT NULL,
 raw_body BYTEA NOT NULL, reason VARCHAR(200) NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(topic,partition_id,offset_id)
);

CREATE SCHEMA inventory;
CREATE TABLE inventory.catalog (
 occurrence_id UUID PRIMARY KEY, version BIGINT NOT NULL CHECK(version>0), content_hash TEXT NOT NULL,
 snapshot TEXT NOT NULL, installed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
-- This service has no allocation tables or allocation APIs until the ownership cutover.
