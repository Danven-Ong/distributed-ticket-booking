-- Forward-only stream scoping preserves existing occurrence messages and receipts.
ALTER TABLE messaging.outbox ADD COLUMN stream_type TEXT NOT NULL DEFAULT 'occurrence';
ALTER TABLE messaging.outbox DROP CONSTRAINT outbox_aggregate_id_sequence_key;
ALTER TABLE messaging.outbox ADD UNIQUE(stream_type,aggregate_id,sequence);
CREATE TABLE messaging.outgoing_sequence (
 stream_type TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL,
 PRIMARY KEY(stream_type,aggregate_id)
);

CREATE TABLE inventory.authority(singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK(singleton), active BOOLEAN NOT NULL DEFAULT FALSE, manifest_hash TEXT);
INSERT INTO inventory.authority(singleton) VALUES(TRUE);
CREATE TABLE inventory.hold(
 id UUID PRIMARY KEY, owner_id UUID NOT NULL, occurrence_id UUID NOT NULL REFERENCES inventory.catalog(occurrence_id),
 created_at TIMESTAMPTZ NOT NULL, expires_at TIMESTAMPTZ NOT NULL CHECK(expires_at>created_at),
 released_at TIMESTAMPTZ, booking_id UUID UNIQUE, checkout_id UUID UNIQUE, payment_id UUID UNIQUE,
 cancelled_at TIMESTAMPTZ, catalog_version BIGINT NOT NULL, content_hash TEXT NOT NULL,
 UNIQUE(id,occurrence_id)
);
CREATE TABLE inventory.hold_seat(
 hold_id UUID NOT NULL, occurrence_id UUID NOT NULL, seat_id UUID NOT NULL, price_minor BIGINT NOT NULL CHECK(price_minor>=0),
 PRIMARY KEY(hold_id,occurrence_id,seat_id),
 FOREIGN KEY(hold_id,occurrence_id) REFERENCES inventory.hold(id,occurrence_id)
);
CREATE TABLE inventory.allocation(
 occurrence_id UUID NOT NULL REFERENCES inventory.catalog(occurrence_id), seat_id UUID NOT NULL,
 hold_id UUID, booking_id UUID, PRIMARY KEY(occurrence_id,seat_id),
 CHECK(hold_id IS NULL OR booking_id IS NULL),
 FOREIGN KEY(hold_id,occurrence_id,seat_id) REFERENCES inventory.hold_seat(hold_id,occurrence_id,seat_id)
);
CREATE INDEX allocation_hold ON inventory.allocation(hold_id) WHERE hold_id IS NOT NULL;
CREATE INDEX allocation_booking ON inventory.allocation(booking_id) WHERE booking_id IS NOT NULL;
CREATE TABLE inventory.operation(
 id UUID PRIMARY KEY, owner_id UUID NOT NULL, kind TEXT NOT NULL, binding TEXT NOT NULL,
 result TEXT NOT NULL, decided_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
INSERT INTO inventory.allocation(occurrence_id,seat_id) SELECT c.occurrence_id,(s->>'id')::uuid FROM inventory.catalog c CROSS JOIN LATERAL jsonb_array_elements(c.snapshot::jsonb->'seats') s;

ALTER TABLE inventory.hold ADD UNIQUE(booking_id,occurrence_id);
ALTER TABLE inventory.hold ADD UNIQUE(id,booking_id,occurrence_id);
CREATE TABLE inventory.purchase_seat(
 booking_id UUID NOT NULL,occurrence_id UUID NOT NULL,seat_id UUID NOT NULL,hold_id UUID NOT NULL,
 PRIMARY KEY(booking_id,occurrence_id,seat_id),
 FOREIGN KEY(hold_id,booking_id,occurrence_id) REFERENCES inventory.hold(id,booking_id,occurrence_id),
 FOREIGN KEY(hold_id,occurrence_id,seat_id) REFERENCES inventory.hold_seat(hold_id,occurrence_id,seat_id)
);
ALTER TABLE inventory.allocation ADD FOREIGN KEY(booking_id,occurrence_id,seat_id) REFERENCES inventory.purchase_seat(booking_id,occurrence_id,seat_id);
