-- Forward-only versioned snapshot for independent projections: every existing attempt gets PaymentFact
-- version 1 (same mapping as PaymentFactOutbox.fact). Later version advances stage version 2 onwards in the
-- same transaction. Attempts, refunds, operations and other outbox streams are not modified.
CREATE FUNCTION pg_temp.utc(t TIMESTAMPTZ) RETURNS TEXT LANGUAGE sql IMMUTABLE AS
 $$ SELECT to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') $$;

WITH s AS (
 SELECT a.id, gen_random_uuid() AS message_id, a.checkout_id, a.previous_payment_id, c.amount_minor, c.currency,
  a.status, a.version, r.id AS refund_id
 FROM payment.attempt a JOIN payment.checkout c USING(client_id,checkout_id)
 LEFT JOIN payment.refund r ON r.payment_id=a.id
), staged AS (
 INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body)
 SELECT message_id, 'payment-facts', id, 1, 'payment.facts.v1', json_build_object(
  'messageId', message_id, 'operationId', message_id, 'type', 'PaymentFact', 'schemaVersion', 1,
  'producer', 'payment', 'aggregateType', 'payment', 'aggregateId', id, 'sequence', 1,
  'correlationId', checkout_id, 'causationId', message_id, 'occurredAt', pg_temp.utc(clock_timestamp()),
  'payload', json_build_object(
   'paymentId', id, 'checkoutId', checkout_id, 'previousPaymentId', previous_payment_id,
   'amountMinor', amount_minor, 'currency', currency, 'status', status, 'paymentVersion', version,
   'capturedMinor', CASE WHEN status IN ('SUCCEEDED','REFUND_PENDING','REFUNDED') THEN amount_minor ELSE 0 END,
   'refundedMinor', CASE WHEN status='REFUNDED' THEN amount_minor ELSE 0 END,
   'refundId', refund_id))::text
 FROM s RETURNING aggregate_id
)
INSERT INTO messaging.outgoing_sequence(stream_type,aggregate_id,sequence)
SELECT 'payment-facts', aggregate_id, 1 FROM staged;
