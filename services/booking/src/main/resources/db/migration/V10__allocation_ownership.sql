-- Forward-only stream scoping preserves existing occurrence messages and receipts.
ALTER TABLE messaging.outbox ADD COLUMN stream_type TEXT NOT NULL DEFAULT 'occurrence';
ALTER TABLE messaging.outbox DROP CONSTRAINT outbox_aggregate_id_sequence_key;
ALTER TABLE messaging.outbox ADD UNIQUE(stream_type,aggregate_id,sequence);
CREATE TABLE messaging.outgoing_sequence (
 stream_type TEXT NOT NULL, aggregate_id UUID NOT NULL, sequence BIGINT NOT NULL,
 PRIMARY KEY(stream_type,aggregate_id)
);

-- Source data is retained, but old allocators cannot write the legacy pointer table.
-- A populated source must be explicitly verified by the quiesced import procedure first.
DO $$ BEGIN
 IF EXISTS(SELECT 1 FROM booking.hold) THEN
  IF to_regclass('booking.inventory_cutover_verified') IS NULL THEN
   RAISE EXCEPTION 'Run the verified Inventory import before upgrading this populated Booking database';
  END IF;
  IF NOT EXISTS(SELECT 1 FROM booking.inventory_cutover_verified WHERE singleton AND verified) THEN
   RAISE EXCEPTION 'Inventory cutover verification is missing';
  END IF;
 END IF;
END $$;
-- Remove only the temporary source fence after the verified ownership transfer.
DO $$ DECLARE t TEXT; BEGIN
 FOREACH t IN ARRAY ARRAY['booking.hold','booking.hold_seat','booking.seat_inventory','booking.checkout','booking.checkout_seat','booking.checkout_request','booking.payment_request','booking.confirmed_booking','booking.booked_seat','booking.cancellation','booking.cancellation_request','catalog.event_occurrence','catalog.seat','catalog.publication'] LOOP
  EXECUTE format('DROP TRIGGER IF EXISTS inventory_cutover_fence ON %s',t);
 END LOOP;
END $$;
ALTER TABLE booking.seat_inventory RENAME TO legacy_seat_inventory;
CREATE FUNCTION booking.reject_legacy_allocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'Allocation authority moved to Inventory'; END $$;
CREATE TRIGGER legacy_allocation_read_only BEFORE INSERT OR UPDATE OR DELETE ON booking.legacy_seat_inventory
 FOR EACH STATEMENT EXECUTE FUNCTION booking.reject_legacy_allocation();
CREATE TABLE booking.inventory_operation(
 id UUID PRIMARY KEY, owner_id UUID NOT NULL REFERENCES auth.account(id), kind TEXT NOT NULL,
 request_key VARCHAR(128), aggregate_type TEXT NOT NULL, aggregate_id UUID NOT NULL,
 hold_id UUID NOT NULL, checkout_id UUID, booking_id UUID,
 catalog_version BIGINT NOT NULL, content_hash TEXT NOT NULL, command TEXT NOT NULL,
 outcome TEXT NOT NULL DEFAULT 'PENDING' CHECK(outcome IN ('PENDING','ACCEPTED','REJECTED','ACTION_REQUIRED')),
 reason TEXT, result TEXT, requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
 next_query_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '5 seconds',
 query_count INTEGER NOT NULL DEFAULT 0, UNIQUE(owner_id,kind,request_key)
);
CREATE INDEX inventory_operation_due ON booking.inventory_operation(next_query_at) WHERE outcome='PENDING';
CREATE UNIQUE INDEX inventory_one_finalization ON booking.inventory_operation(checkout_id) WHERE kind='FinalizeAllocation';
CREATE UNIQUE INDEX inventory_one_cancellation ON booking.inventory_operation(booking_id) WHERE kind='CancelAllocation';
ALTER TABLE booking.hold ADD COLUMN catalog_version BIGINT;
ALTER TABLE booking.hold ADD COLUMN content_hash TEXT;
ALTER TABLE booking.payment_request DROP CONSTRAINT payment_request_phase_check;
ALTER TABLE booking.payment_request ADD CHECK(phase IN ('HANDOFF','POLL','REFUND','DONE','INVENTORY'));
CREATE TABLE booking.cancellation_intent_key(owner_id UUID NOT NULL REFERENCES auth.account(id),request_key VARCHAR(128) NOT NULL,booking_id UUID NOT NULL REFERENCES booking.confirmed_booking(id),PRIMARY KEY(owner_id,request_key));
DO $$ BEGIN
 IF to_regclass('booking.inventory_cutover_verified') IS NOT NULL THEN
  INSERT INTO catalog.publication(occurrence_id,version,content_hash,snapshot,message_id,status,ready_at)
  SELECT (c->>'occurrence_id')::uuid,(c->>'version')::bigint,c->>'content_hash',c->>'snapshot',(c->>'message_id')::uuid,'INVENTORY_READY',clock_timestamp()
  FROM booking.inventory_cutover_verified v CROSS JOIN LATERAL jsonb_array_elements(v.plan->'catalogs') c
  ON CONFLICT(occurrence_id) DO UPDATE SET status='INVENTORY_READY',reason=NULL,ready_at=clock_timestamp();
  UPDATE booking.hold h SET catalog_version=c.version,content_hash=c.content_hash FROM catalog.publication c WHERE c.occurrence_id=h.occurrence_id;
 END IF;
END $$;
