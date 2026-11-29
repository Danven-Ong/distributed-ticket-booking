-- Forward-only versioned snapshot for independent projections: every existing checkout gets CheckoutFact
-- version 1 (same mapping as CheckoutRepository.fact). Later changes stage version 2 onwards in the same
-- transaction as the change. Existing rows, IDs and other outbox streams are not modified.
CREATE FUNCTION pg_temp.utc(t TIMESTAMPTZ) RETURNS TEXT LANGUAGE sql IMMUTABLE AS
 $$ SELECT to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') $$;

WITH s AS (
 SELECT c.id, gen_random_uuid() AS message_id, h.occurrence_id,
  (SELECT count(*) FROM booking.checkout_seat x WHERE x.checkout_id=c.id) AS seats,
  c.amount_minor, c.currency, c.resolution, b.id AS booking_id, b.confirmed_at, k.cancelled_at, c.created_at
 FROM booking.checkout c JOIN booking.hold h ON h.id=c.hold_id
 LEFT JOIN booking.confirmed_booking b ON b.checkout_id=c.id
 LEFT JOIN booking.cancellation k ON k.booking_id=b.id
), staged AS (
 INSERT INTO messaging.outbox(id,stream_type,aggregate_id,sequence,topic,body)
 SELECT message_id, 'checkout-facts', id, 1, 'booking.facts.v1', json_build_object(
  'messageId', message_id, 'operationId', message_id, 'type', 'CheckoutFact', 'schemaVersion', 1,
  'producer', 'booking', 'aggregateType', 'checkout', 'aggregateId', id, 'sequence', 1,
  'correlationId', id, 'causationId', message_id, 'occurredAt', pg_temp.utc(clock_timestamp()),
  'payload', json_build_object(
   'checkoutId', id, 'occurrenceId', occurrence_id, 'seatCount', seats, 'amountMinor', amount_minor,
   'currency', currency, 'resolution', resolution, 'bookingId', booking_id,
   'confirmedAt', pg_temp.utc(confirmed_at), 'cancelledAt', pg_temp.utc(cancelled_at),
   'createdAt', pg_temp.utc(created_at)))::text
 FROM s RETURNING aggregate_id
)
INSERT INTO messaging.outgoing_sequence(stream_type,aggregate_id,sequence)
SELECT 'checkout-facts', aggregate_id, 1 FROM staged;
