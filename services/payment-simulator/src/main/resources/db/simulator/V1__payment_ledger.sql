CREATE TABLE simulator.payment (
    id UUID PRIMARY KEY,
    amount_minor BIGINT NOT NULL CHECK (amount_minor>=0),
    currency VARCHAR(3) NOT NULL CHECK (currency='SGD'),
    deadline TIMESTAMPTZ NOT NULL,
    status VARCHAR(10) NOT NULL CHECK (status IN ('PENDING','DECLINED','SUCCEEDED','REFUNDED')),
    complete_at TIMESTAMPTZ NOT NULL,
    lose_response BOOLEAN NOT NULL DEFAULT FALSE,
    lose_refund_response BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
-- The simulator itself guarantees that terminal decline cannot later become a charge.
CREATE FUNCTION simulator.check_payment_transition() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.id, OLD.amount_minor, OLD.currency, OLD.deadline) IS DISTINCT FROM
       (NEW.id, NEW.amount_minor, NEW.currency, NEW.deadline) THEN
        RAISE EXCEPTION 'Immutable payment binding';
    END IF;
    IF OLD.status <> NEW.status AND NOT
       ((OLD.status='PENDING' AND NEW.status='SUCCEEDED') OR
        (OLD.status='SUCCEEDED' AND NEW.status='REFUNDED')) THEN
        RAISE EXCEPTION 'Invalid terminal payment transition';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER payment_transition BEFORE UPDATE ON simulator.payment
    FOR EACH ROW EXECUTE FUNCTION simulator.check_payment_transition();
