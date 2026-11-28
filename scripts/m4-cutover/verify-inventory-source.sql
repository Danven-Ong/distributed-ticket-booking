-- Source verification and write fence. Caller loads the same cutover_plan document.
-- Do not bypass a mismatch: export again after investigating unexpected writes.
LOCK TABLE booking.hold,booking.hold_seat,booking.seat_inventory,booking.checkout,booking.checkout_seat,
 booking.checkout_request,booking.payment_request,booking.confirmed_booking,booking.booked_seat,
 booking.cancellation,booking.cancellation_request,catalog.event_occurrence,catalog.seat,catalog.publication IN SHARE ROW EXCLUSIVE MODE;
DO $$ DECLARE t TEXT; expected JSONB; actual JSONB; BEGIN
 FOR t,expected IN SELECT key,value FROM cutover_plan p CROSS JOIN LATERAL jsonb_each(p.document->'source'->'tables') LOOP
  IF t<>ALL(ARRAY['catalog.event_occurrence','catalog.seat','catalog.publication','booking.hold','booking.hold_seat','booking.seat_inventory','booking.checkout','booking.checkout_seat','booking.checkout_request','booking.payment_request','booking.confirmed_booking','booking.booked_seat','booking.cancellation','booking.cancellation_request']) THEN RAISE EXCEPTION 'Unexpected source table'; END IF;
  EXECUTE format('SELECT COALESCE(jsonb_agg(to_jsonb(r) ORDER BY to_jsonb(r)::text),''[]''::jsonb) FROM %s r',t) INTO actual;
  SELECT COALESCE(jsonb_agg(x ORDER BY x::text),'[]'::jsonb) INTO expected FROM jsonb_array_elements(expected) x;
  IF actual<>expected THEN RAISE EXCEPTION 'Source changed since export: %',t; END IF;
 END LOOP;
END $$;
CREATE TABLE booking.inventory_cutover_verified(singleton BOOLEAN PRIMARY KEY CHECK(singleton),verified BOOLEAN NOT NULL,manifest_hash TEXT NOT NULL,plan JSONB NOT NULL);
INSERT INTO booking.inventory_cutover_verified SELECT TRUE,TRUE,document->>'sourceHash',document FROM cutover_plan;
CREATE FUNCTION booking.fence_inventory_cutover() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'Inventory cutover in progress; source writers must remain stopped'; END $$;
DO $$ DECLARE t TEXT; BEGIN
 FOREACH t IN ARRAY ARRAY['booking.hold','booking.hold_seat','booking.seat_inventory','booking.checkout','booking.checkout_seat','booking.checkout_request','booking.payment_request','booking.confirmed_booking','booking.booked_seat','booking.cancellation','booking.cancellation_request','catalog.event_occurrence','catalog.seat','catalog.publication'] LOOP
  EXECUTE format('CREATE TRIGGER inventory_cutover_fence BEFORE INSERT OR UPDATE OR DELETE ON %s FOR EACH STATEMENT EXECUTE FUNCTION booking.fence_inventory_cutover()',t);
 END LOOP;
END $$;
