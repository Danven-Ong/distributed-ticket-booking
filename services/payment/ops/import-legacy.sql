-- Operated once during the reviewed V5 cutover; never loaded by the running booking service.
BEGIN;
CREATE TEMP TABLE legacy AS
SELECT * FROM jsonb_to_recordset('__LEGACY_JSON__'::jsonb) AS x(
    checkout_id UUID,amount_minor BIGINT,currency TEXT,deadline TIMESTAMPTZ,
    payment_id UUID,previous_attempt_id UUID,status TEXT,created_at TIMESTAMPTZ,current_payment_id UUID);
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM legacy WHERE status NOT IN ('DECLINED','SUCCEEDED','REFUNDED')) THEN
        RAISE EXCEPTION 'Unresolved legacy financial work is not eligible for this cutover';
    END IF;
END $$;
INSERT INTO payment.checkout(client_id,checkout_id,amount_minor,currency,hold_deadline)
SELECT DISTINCT 'booking',checkout_id,amount_minor,currency,deadline FROM legacy ON CONFLICT DO NOTHING;
INSERT INTO payment.attempt(id,client_id,checkout_id,previous_payment_id,status,created_at)
SELECT payment_id,'booking',checkout_id,previous_attempt_id,status,created_at FROM legacy ON CONFLICT DO NOTHING;
INSERT INTO payment.refund(id,payment_id)
SELECT payment_id,payment_id FROM legacy WHERE status='REFUNDED' ON CONFLICT DO NOTHING;
UPDATE payment.checkout c SET current_payment_id=x.current_payment_id FROM
    (SELECT DISTINCT checkout_id,current_payment_id FROM legacy) x
WHERE c.client_id='booking' AND c.checkout_id=x.checkout_id AND c.current_payment_id IS NULL;
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM legacy l LEFT JOIN payment.attempt a ON a.id=l.payment_id
        LEFT JOIN payment.checkout c ON c.client_id=a.client_id AND c.checkout_id=a.checkout_id
        WHERE a.id IS NULL OR (a.client_id,a.checkout_id,a.previous_payment_id,a.status,c.amount_minor,c.currency,c.hold_deadline)
          IS DISTINCT FROM ('booking'::TEXT,l.checkout_id,l.previous_attempt_id,l.status,l.amount_minor,l.currency,l.deadline)) THEN
        RAISE EXCEPTION 'Imported payment binding or outcome does not match legacy export';
    END IF;
    IF EXISTS(SELECT 1 FROM legacy l JOIN payment.checkout c ON c.client_id='booking' AND c.checkout_id=l.checkout_id
        WHERE c.current_payment_id IS DISTINCT FROM l.current_payment_id) THEN
        RAISE EXCEPTION 'Current payment identity differs from legacy checkout';
    END IF;
END $$;
COMMIT;
