-- Consumer start records (forward-only). Workflow consumers run with auto.offset.reset=none, so Kafka never picks a
-- start position. This table is the service's memory of where each consumed partition started: a partition with no
-- committed offset and no record is new and starts at the log start; one with a record has lost its saved position,
-- and is refused rather than silently skipped. Partitions consumed before this migration adopt their committed offset
-- on first assignment. Previous binaries ignore this table.
CREATE TABLE messaging.consumer_start (
 group_id TEXT NOT NULL, topic TEXT NOT NULL, partition_id INTEGER NOT NULL CHECK (partition_id>=0),
 initial_offset BIGINT NOT NULL CHECK (initial_offset>=0), adopted BOOLEAN NOT NULL,
 recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(group_id,topic,partition_id)
);
