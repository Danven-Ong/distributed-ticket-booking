-- Reporting's own store: current state per checkout and payment, fenced by fact version. No foreign keys between
-- the two projections: a payment fact may arrive before its checkout fact.
CREATE TABLE reporting.checkout_projection (
 checkout_id UUID PRIMARY KEY,
 occurrence_id UUID NOT NULL,
 seat_count INTEGER NOT NULL CHECK(seat_count BETWEEN 1 AND 6),
 amount_minor BIGINT NOT NULL CHECK(amount_minor>=0),
 currency CHAR(3) NOT NULL CHECK(currency='SGD'),
 resolution VARCHAR(20) NOT NULL CHECK(resolution IN ('OPEN','CONFIRMED','REFUND_REQUIRED','EXPIRED','CANCELLED')),
 booking_id UUID, confirmed_at TIMESTAMPTZ, cancelled_at TIMESTAMPTZ,
 created_at TIMESTAMPTZ NOT NULL,
 version BIGINT NOT NULL CHECK(version>0),
 body_hash CHAR(64) NOT NULL,
 fact_occurred_at TIMESTAMPTZ NOT NULL,
 applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 CHECK((resolution IN ('CONFIRMED','CANCELLED')) = (booking_id IS NOT NULL)),
 CHECK((booking_id IS NULL) = (confirmed_at IS NULL)),
 CHECK((resolution='CANCELLED') = (cancelled_at IS NOT NULL))
);
CREATE INDEX checkout_projection_occurrence ON reporting.checkout_projection(occurrence_id);

CREATE TABLE reporting.payment_projection (
 payment_id UUID PRIMARY KEY,
 checkout_id UUID NOT NULL,
 previous_payment_id UUID,
 amount_minor BIGINT NOT NULL CHECK(amount_minor>=0),
 currency CHAR(3) NOT NULL CHECK(currency='SGD'),
 status VARCHAR(20) NOT NULL CHECK(status IN ('PENDING','DECLINED','SUCCEEDED','REFUND_PENDING','REFUNDED')),
 payment_version BIGINT NOT NULL CHECK(payment_version>=0),
 captured_minor BIGINT NOT NULL CHECK(captured_minor>=0),
 refunded_minor BIGINT NOT NULL CHECK(refunded_minor>=0),
 refund_id UUID,
 version BIGINT NOT NULL CHECK(version>0),
 body_hash CHAR(64) NOT NULL,
 fact_occurred_at TIMESTAMPTZ NOT NULL,
 applied_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX payment_projection_checkout ON reporting.payment_projection(checkout_id);

-- One row per source topic: processing stamps and counters (written with each record) and lag samples
-- (written by the freshness sampler). A fresh database starts REBUILDING: history replays from the earliest offset.
CREATE TABLE reporting.source_status (
 source VARCHAR(10) PRIMARY KEY CHECK(source IN ('booking','payment')),
 topic TEXT NOT NULL UNIQUE,
 last_applied_at TIMESTAMPTZ,
 last_processed_at TIMESTAMPTZ,
 last_fact_occurred_at TIMESTAMPTZ,
 applied_count BIGINT NOT NULL DEFAULT 0,
 duplicate_count BIGINT NOT NULL DEFAULT 0,
 stale_count BIGINT NOT NULL DEFAULT 0,
 lag_records BIGINT,
 lag_sampled_at TIMESTAMPTZ,
 caught_up_at TIMESTAMPTZ,
 rebuild_started_at TIMESTAMPTZ
);
INSERT INTO reporting.source_status(source,topic,rebuild_started_at) VALUES
 ('booking','booking.facts.v1',clock_timestamp()),
 ('payment','payment.facts.v1',clock_timestamp());

-- Shared kafka-messaging tables Reporting uses: quarantine plus the outbox that publishes its diagnostics.
-- No receipt or stream_position tables: facts are deduplicated by the projection's version and body hash.
CREATE SCHEMA messaging;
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
