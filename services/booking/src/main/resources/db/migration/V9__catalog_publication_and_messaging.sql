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

CREATE TABLE catalog.publication (
 occurrence_id UUID PRIMARY KEY REFERENCES catalog.event_occurrence(id),
 version BIGINT NOT NULL CHECK(version>0), content_hash TEXT NOT NULL, snapshot TEXT NOT NULL,
 message_id UUID NOT NULL UNIQUE, status TEXT NOT NULL CHECK(status IN ('PUBLISHING','INVENTORY_READY','REJECTED')),
 reason TEXT, published_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), ready_at TIMESTAMPTZ
);
-- Publication freezes sale terms. Locking the occurrence serializes publication with seat edits.
CREATE FUNCTION catalog.guard_published_terms() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE occurrence UUID;
BEGIN
 IF TG_TABLE_NAME='seat' THEN
   IF TG_OP='UPDATE' AND OLD.occurrence_id<>NEW.occurrence_id THEN
     RAISE EXCEPTION 'Seat occurrence identity is immutable';
   END IF;
   occurrence := CASE WHEN TG_OP='DELETE' THEN OLD.occurrence_id ELSE NEW.occurrence_id END;
   PERFORM 1 FROM catalog.event_occurrence WHERE id=occurrence FOR UPDATE;
 ELSE
   occurrence := OLD.id;
 END IF;
 IF EXISTS(SELECT 1 FROM catalog.publication WHERE occurrence_id=occurrence) THEN
   RAISE EXCEPTION 'Published catalog terms are immutable';
 END IF;
 RETURN CASE WHEN TG_OP='DELETE' THEN OLD ELSE NEW END;
END $$;
CREATE TRIGGER freeze_published_event BEFORE UPDATE OR DELETE ON catalog.event_occurrence
 FOR EACH ROW EXECUTE FUNCTION catalog.guard_published_terms();
CREATE TRIGGER freeze_published_seat BEFORE INSERT OR UPDATE OR DELETE ON catalog.seat
 FOR EACH ROW EXECUTE FUNCTION catalog.guard_published_terms();
