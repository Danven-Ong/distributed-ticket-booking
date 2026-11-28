-- Forward-only: Booking drives Payment only over Kafka from this version. Unresolved HTTP-era requests keep
-- their IDs; PaymentReconciliationWorker first sends their original command (same operation ID, so Payment
-- converges on the attempt or refund it already has) and only then queries status.
ALTER TABLE booking.payment_request ADD COLUMN payment_sent_at TIMESTAMPTZ;
ALTER TABLE booking.payment_request ADD COLUMN refund_sent_at TIMESTAMPTZ;
-- A request past HANDOFF was accepted over HTTP; only HANDOFF and REFUND rows still owe a Kafka command.
UPDATE booking.payment_request SET payment_sent_at=created_at WHERE phase<>'HANDOFF';
CREATE UNIQUE INDEX payment_request_refund_command ON booking.payment_request(refund_command_id)
    WHERE refund_command_id IS NOT NULL;
