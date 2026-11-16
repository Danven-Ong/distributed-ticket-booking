-- Runs only after rehearsal.source has loaded both versioned manifests in one transaction.
-- Never activates Inventory, mutates source stores or contacts a provider.
DO $$ BEGIN
 IF (SELECT count(*) FROM rehearsal.source)<>2 OR EXISTS(
   SELECT 1 FROM rehearsal.source WHERE document->>'schemaVersion' IS DISTINCT FROM '1' OR document->>'kind' IS DISTINCT FROM kind
     OR jsonb_typeof(document->'tables') IS DISTINCT FROM 'object'
 ) THEN RAISE EXCEPTION 'Unsupported or incomplete manifests'; END IF;
 IF NOT EXISTS(SELECT 1 FROM rehearsal.source WHERE kind='booking' AND (document->'tables') ?& ARRAY[
   'catalog.event_occurrence','catalog.seat','booking.hold','booking.hold_seat','booking.seat_inventory',
   'booking.checkout','booking.checkout_seat','booking.checkout_request','booking.payment_request',
   'booking.confirmed_booking','booking.booked_seat','booking.cancellation','booking.cancellation_request'])
 OR NOT EXISTS(SELECT 1 FROM rehearsal.source WHERE kind='payment' AND (document->'tables') ?& ARRAY[
   'payment.checkout','payment.attempt','payment.command','payment.refund']) THEN
   RAISE EXCEPTION 'Required source tables missing';
 END IF;
END $$;
CREATE TABLE rehearsal.record (owner TEXT NOT NULL, relation TEXT NOT NULL, body JSONB NOT NULL);
INSERT INTO rehearsal.record
SELECT s.kind,t.key,r.value FROM rehearsal.source s
CROSS JOIN LATERAL jsonb_each(s.document->'tables') t
CROSS JOIN LATERAL jsonb_array_elements(t.value) r;

-- These are extraction representations, not live target-service tables.
CREATE TABLE rehearsal.hold AS SELECT body FROM rehearsal.record WHERE relation='booking.hold';
CREATE UNIQUE INDEX hold_identity ON rehearsal.hold((body->>'id'));
CREATE UNIQUE INDEX hold_idempotency ON rehearsal.hold((body->>'owner_id'),(body->>'idempotency_key'));
CREATE TABLE rehearsal.hold_membership AS SELECT body FROM rehearsal.record WHERE relation='booking.hold_seat';
CREATE TABLE rehearsal.allocation AS SELECT body FROM rehearsal.record WHERE relation='booking.seat_inventory';
CREATE UNIQUE INDEX allocation_identity ON rehearsal.allocation((body->>'occurrence_id'),(body->>'seat_id'));
CREATE TABLE rehearsal.booking_history AS SELECT body FROM rehearsal.record WHERE relation IN ('booking.confirmed_booking','booking.booked_seat','booking.cancellation','booking.cancellation_request');
CREATE TABLE rehearsal.purchase_history AS SELECT body FROM rehearsal.record WHERE relation IN ('booking.checkout','booking.checkout_seat','booking.checkout_request','booking.payment_request');
CREATE TABLE rehearsal.financial_history AS SELECT relation,body FROM rehearsal.record WHERE owner='payment';

DO $$ BEGIN
 IF EXISTS(
   SELECT 1 FROM rehearsal.record c WHERE c.relation='booking.checkout' AND NOT EXISTS(
     SELECT 1 FROM rehearsal.hold h WHERE h.body->>'id'=c.body->>'hold_id' AND h.body->>'owner_id'=c.body->>'owner_id')
 ) THEN RAISE EXCEPTION 'Checkout hold identity mismatch'; END IF;
 IF EXISTS(
   SELECT 1 FROM rehearsal.record c WHERE c.relation='booking.checkout' AND
     (c.body->>'amount_minor')::bigint IS DISTINCT FROM
       (SELECT sum((s.body->>'price_minor')::bigint) FROM rehearsal.record s WHERE s.relation='booking.checkout_seat' AND s.body->>'checkout_id'=c.body->>'id')
 ) THEN RAISE EXCEPTION 'Purchase price snapshot mismatch'; END IF;
 IF EXISTS(
   SELECT 1 FROM rehearsal.allocation a WHERE a.body->>'hold_id' IS NOT NULL AND (
     a.body->>'booking_id' IS NOT NULL OR NOT EXISTS(
       SELECT 1 FROM rehearsal.hold h JOIN rehearsal.hold_membership m ON m.body->>'hold_id'=h.body->>'id'
       WHERE h.body->>'id'=a.body->>'hold_id' AND m.body->>'seat_id'=a.body->>'seat_id'
       AND m.body->>'occurrence_id'=a.body->>'occurrence_id'))
 ) THEN RAISE EXCEPTION 'Invalid current hold pointer'; END IF;
 IF EXISTS(
   SELECT 1 FROM rehearsal.allocation a WHERE a.body->>'booking_id' IS NOT NULL AND (
     NOT EXISTS(SELECT 1 FROM rehearsal.record b WHERE b.relation='booking.booked_seat'
       AND b.body->>'booking_id'=a.body->>'booking_id' AND b.body->>'seat_id'=a.body->>'seat_id'
       AND b.body->>'occurrence_id'=a.body->>'occurrence_id')
     OR EXISTS(SELECT 1 FROM rehearsal.record c WHERE c.relation='booking.cancellation' AND c.body->>'booking_id'=a.body->>'booking_id'))
 ) THEN RAISE EXCEPTION 'Invalid current booking pointer'; END IF;
 IF EXISTS(
   SELECT 1 FROM rehearsal.record b JOIN rehearsal.record s ON s.relation='booking.booked_seat'
     AND s.body->>'booking_id'=b.body->>'id'
   WHERE b.relation='booking.confirmed_booking'
     AND NOT EXISTS(SELECT 1 FROM rehearsal.record c WHERE c.relation='booking.cancellation' AND c.body->>'booking_id'=b.body->>'id')
     AND NOT EXISTS(SELECT 1 FROM rehearsal.allocation a WHERE a.body->>'booking_id'=b.body->>'id'
       AND a.body->>'seat_id'=s.body->>'seat_id' AND a.body->>'occurrence_id'=s.body->>'occurrence_id')
 ) THEN RAISE EXCEPTION 'Confirmed booking missing current allocation'; END IF;
 IF EXISTS(
   SELECT 1 FROM rehearsal.record r JOIN rehearsal.record c ON c.relation='booking.checkout' AND c.body->>'id'=r.body->>'checkout_id'
   WHERE r.relation='booking.payment_request' AND r.body->>'payment_id' IS NOT NULL AND NOT EXISTS(
     SELECT 1 FROM rehearsal.record p JOIN rehearsal.record pc ON pc.relation='payment.checkout'
       AND pc.body->>'checkout_id'=p.body->>'checkout_id' AND pc.body->>'client_id'=p.body->>'client_id'
     WHERE p.relation='payment.attempt' AND p.body->>'id'=r.body->>'payment_id'
       AND p.body->>'checkout_id'=c.body->>'id'
       AND p.body->>'previous_payment_id' IS NOT DISTINCT FROM r.body->>'previous_payment_id'
       AND (pc.body->>'amount_minor')::bigint=(c.body->>'amount_minor')::bigint
       AND pc.body->>'currency'=c.body->>'currency'
       AND (pc.body->>'hold_deadline')::timestamptz=(c.body->>'deadline')::timestamptz)
 ) THEN RAISE EXCEPTION 'Financial purchase binding mismatch'; END IF;
 IF EXISTS(
   SELECT 1 FROM rehearsal.record r WHERE r.relation='booking.payment_request' AND r.body->>'refund_id' IS NOT NULL
   AND NOT EXISTS(SELECT 1 FROM rehearsal.record f WHERE f.relation='payment.refund'
     AND f.body->>'id'=r.body->>'refund_id' AND f.body->>'payment_id'=r.body->>'payment_id')
 ) THEN RAISE EXCEPTION 'Refund identity mismatch'; END IF;
END $$;
-- JSONB copies preserve every source field, including unknown work, keys, generation and deadlines.
SELECT relation,count(*) AS preserved_rows FROM rehearsal.record GROUP BY relation ORDER BY relation;
SELECT count(*) AS unresolved_payment_records FROM rehearsal.financial_history
 WHERE relation='payment.attempt' AND body->>'status' IN ('PENDING','REFUND_PENDING');
