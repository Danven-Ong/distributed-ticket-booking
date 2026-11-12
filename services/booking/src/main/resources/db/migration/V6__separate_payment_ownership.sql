-- V5 is retained unchanged: existing local installations have already applied it.
-- Export/import legacy financial facts into the payment-owned database before upgrading.
DO $$ DECLARE missing BOOLEAN; BEGIN
    IF EXISTS(SELECT 1 FROM booking.payment_attempt) THEN
        IF to_regclass('booking.payment_cutover_verified') IS NULL THEN
            RAISE EXCEPTION 'Run the verified payment import before upgrading this existing V5 database';
        END IF;
        EXECUTE 'SELECT EXISTS(SELECT 1 FROM booking.payment_attempt a LEFT JOIN booking.payment_cutover_verified v ON v.payment_id=a.id WHERE v.payment_id IS NULL)' INTO missing;
        IF missing THEN RAISE EXCEPTION 'Legacy payments missing verified cutover markers'; END IF;
    END IF;
END $$;
CREATE TABLE booking.payment_request (
    id UUID PRIMARY KEY,
    checkout_id UUID NOT NULL REFERENCES booking.checkout(id),
    previous_payment_id UUID UNIQUE,
    payment_id UUID UNIQUE,
    phase VARCHAR(10) NOT NULL DEFAULT 'HANDOFF' CHECK(phase IN ('HANDOFF','POLL','REFUND','DONE')),
    observed_status VARCHAR(20),
    observed_version BIGINT NOT NULL DEFAULT -1,
    observed_at TIMESTAMPTZ,
    payment_attention BOOLEAN NOT NULL DEFAULT FALSE,
    refund_command_id UUID,
    refund_id UUID,
    action_required BOOLEAN NOT NULL DEFAULT FALSE,
    phase_started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    next_poll_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    poll_count INTEGER NOT NULL DEFAULT 0,
    last_error VARCHAR(200),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(checkout_id,id)
);
CREATE UNIQUE INDEX payment_request_one_initial ON booking.payment_request(checkout_id) WHERE previous_payment_id IS NULL;
CREATE INDEX payment_request_due ON booking.payment_request(next_poll_at) WHERE phase<>'DONE' AND NOT action_required;
ALTER TABLE booking.checkout ADD COLUMN resolution VARCHAR(20) NOT NULL DEFAULT 'OPEN'
    CHECK(resolution IN ('OPEN','CONFIRMED','REFUND_REQUIRED','EXPIRED'));
INSERT INTO booking.payment_request(id,checkout_id,previous_payment_id,payment_id,phase,observed_status,observed_version,observed_at,created_at)
SELECT id,checkout_id,previous_attempt_id,id,'DONE',status,0,clock_timestamp(),created_at FROM booking.payment_attempt;
UPDATE booking.checkout c SET resolution=CASE
    WHEN EXISTS(SELECT 1 FROM booking.confirmed_booking b WHERE b.checkout_id=c.id) THEN 'CONFIRMED'
    WHEN EXISTS(SELECT 1 FROM booking.payment_attempt a WHERE a.id=c.current_attempt_id AND a.status='REFUNDED') THEN 'REFUND_REQUIRED'
    ELSE 'OPEN' END;
-- Refuse to hide unresolved legacy work. The reviewed cutover supports terminal records only.
DO $$ BEGIN
    IF EXISTS(SELECT 1 FROM booking.payment_attempt WHERE status NOT IN ('DECLINED','SUCCEEDED','REFUNDED')) THEN
        RAISE EXCEPTION 'Resolve legacy financial work before payment-service cutover';
    END IF;
END $$;
ALTER TABLE booking.checkout DROP CONSTRAINT checkout_id_current_attempt_id_fkey;
ALTER TABLE booking.checkout RENAME COLUMN current_attempt_id TO current_request_id;
ALTER TABLE booking.checkout ADD FOREIGN KEY(id,current_request_id) REFERENCES booking.payment_request(checkout_id,id);
ALTER TABLE booking.checkout_request DROP CONSTRAINT checkout_request_checkout_id_attempt_id_fkey;
ALTER TABLE booking.checkout_request RENAME COLUMN attempt_id TO payment_request_id;
ALTER TABLE booking.checkout_request ADD FOREIGN KEY(checkout_id,payment_request_id) REFERENCES booking.payment_request(checkout_id,id);
DROP TABLE booking.payment_attempt;
DROP TABLE IF EXISTS booking.payment_cutover_verified;
