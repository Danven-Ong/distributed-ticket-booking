CREATE TABLE payment.checkout (
    client_id TEXT NOT NULL,
    checkout_id UUID NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency VARCHAR(3) NOT NULL CHECK (currency='SGD'),
    hold_deadline TIMESTAMPTZ NOT NULL,
    current_payment_id UUID,
    PRIMARY KEY(client_id,checkout_id)
);
CREATE TABLE payment.attempt (
    id UUID PRIMARY KEY,
    client_id TEXT NOT NULL,
    checkout_id UUID NOT NULL,
    previous_payment_id UUID UNIQUE,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','DECLINED','SUCCEEDED','REFUND_PENDING','REFUNDED')),
    version BIGINT NOT NULL DEFAULT 0,
    action_required BOOLEAN NOT NULL DEFAULT FALSE,
    phase_started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    next_poll_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    poll_count INTEGER NOT NULL DEFAULT 0,
    last_error VARCHAR(200),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(client_id,checkout_id,id),
    FOREIGN KEY(client_id,checkout_id) REFERENCES payment.checkout(client_id,checkout_id),
    FOREIGN KEY(client_id,checkout_id,previous_payment_id) REFERENCES payment.attempt(client_id,checkout_id,id)
);
CREATE UNIQUE INDEX one_initial_payment ON payment.attempt(client_id,checkout_id) WHERE previous_payment_id IS NULL;
CREATE UNIQUE INDEX one_unresolved_payment ON payment.attempt(client_id,checkout_id) WHERE status IN ('PENDING','REFUND_PENDING');
CREATE INDEX due_financial_work ON payment.attempt(next_poll_at) WHERE status IN ('PENDING','REFUND_PENDING') AND NOT action_required;
ALTER TABLE payment.checkout ADD FOREIGN KEY(client_id,checkout_id,current_payment_id) REFERENCES payment.attempt(client_id,checkout_id,id);
CREATE TABLE payment.command (
    client_id TEXT NOT NULL,
    operation VARCHAR(10) NOT NULL CHECK(operation IN ('ATTEMPT','REFUND')),
    request_key VARCHAR(128) NOT NULL,
    binding TEXT NOT NULL,
    payment_id UUID REFERENCES payment.attempt(id),
    PRIMARY KEY(client_id,operation,request_key)
);
CREATE TABLE payment.refund (
    id UUID PRIMARY KEY,
    payment_id UUID NOT NULL UNIQUE REFERENCES payment.attempt(id),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE FUNCTION payment.guard_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.id,OLD.client_id,OLD.checkout_id,OLD.previous_payment_id) IS DISTINCT FROM
       (NEW.id,NEW.client_id,NEW.checkout_id,NEW.previous_payment_id) THEN
        RAISE EXCEPTION 'Immutable attempt identity';
    END IF;
    IF OLD.status<>NEW.status AND NOT
       ((OLD.status='PENDING' AND NEW.status IN ('DECLINED','SUCCEEDED')) OR
        (OLD.status='SUCCEEDED' AND NEW.status='REFUND_PENDING') OR
        (OLD.status='REFUND_PENDING' AND NEW.status='REFUNDED')) THEN
        RAISE EXCEPTION 'Invalid financial transition';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER immutable_financial_result BEFORE UPDATE ON payment.attempt
    FOR EACH ROW EXECUTE FUNCTION payment.guard_attempt();
