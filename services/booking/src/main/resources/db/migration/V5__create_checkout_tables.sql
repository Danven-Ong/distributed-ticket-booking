CREATE TABLE booking.checkout (
    id UUID PRIMARY KEY,
    owner_id UUID NOT NULL REFERENCES auth.account(id),
    hold_id UUID NOT NULL UNIQUE REFERENCES booking.hold(id),
    amount_minor BIGINT NOT NULL CHECK (amount_minor >= 0),
    currency VARCHAR(3) NOT NULL CHECK (currency = 'SGD'),
    deadline TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    current_attempt_id UUID
);
CREATE TABLE booking.checkout_seat (
    checkout_id UUID NOT NULL REFERENCES booking.checkout(id),
    seat_id UUID NOT NULL,
    price_minor BIGINT NOT NULL CHECK (price_minor >= 0),
    PRIMARY KEY (checkout_id, seat_id)
);
CREATE TABLE booking.payment_attempt (
    id UUID PRIMARY KEY,
    checkout_id UUID NOT NULL REFERENCES booking.checkout(id),
    previous_attempt_id UUID UNIQUE,
    status VARCHAR(20) NOT NULL DEFAULT 'PENDING'
        CHECK (status IN ('PENDING','DECLINED','SUCCEEDED','REFUND_PENDING','REFUNDED')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    phase_started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    next_poll_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    poll_count INTEGER NOT NULL DEFAULT 0 CHECK (poll_count >= 0),
    action_required BOOLEAN NOT NULL DEFAULT FALSE,
    last_error VARCHAR(200),
    UNIQUE (checkout_id, id),
    FOREIGN KEY (checkout_id, previous_attempt_id) REFERENCES booking.payment_attempt(checkout_id, id)
);
CREATE UNIQUE INDEX payment_attempt_one_unresolved ON booking.payment_attempt(checkout_id)
    WHERE status IN ('PENDING','REFUND_PENDING');
CREATE INDEX payment_attempt_due ON booking.payment_attempt(next_poll_at)
    WHERE status IN ('PENDING','REFUND_PENDING') AND NOT action_required;
ALTER TABLE booking.checkout ADD FOREIGN KEY (id, current_attempt_id)
    REFERENCES booking.payment_attempt(checkout_id, id);
CREATE TABLE booking.checkout_request (
    owner_id UUID NOT NULL REFERENCES auth.account(id),
    operation VARCHAR(10) NOT NULL CHECK (operation IN ('CHECKOUT','ATTEMPT')),
    request_key VARCHAR(128) NOT NULL CHECK (request_key ~ '^[A-Za-z0-9._:-]{1,128}$'),
    binding TEXT NOT NULL,
    checkout_id UUID NOT NULL REFERENCES booking.checkout(id),
    attempt_id UUID NOT NULL,
    PRIMARY KEY (owner_id, operation, request_key),
    FOREIGN KEY (checkout_id, attempt_id) REFERENCES booking.payment_attempt(checkout_id, id)
);
CREATE TABLE booking.confirmed_booking (
    id UUID PRIMARY KEY,
    checkout_id UUID NOT NULL UNIQUE REFERENCES booking.checkout(id),
    hold_id UUID NOT NULL UNIQUE REFERENCES booking.hold(id),
    occurrence_id UUID NOT NULL REFERENCES catalog.event_occurrence(id),
    confirmed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (id, occurrence_id)
);
CREATE TABLE booking.booked_seat (
    booking_id UUID NOT NULL,
    occurrence_id UUID NOT NULL,
    seat_id UUID NOT NULL,
    PRIMARY KEY (booking_id, occurrence_id, seat_id),
    UNIQUE (occurrence_id, seat_id),
    FOREIGN KEY (booking_id, occurrence_id) REFERENCES booking.confirmed_booking(id, occurrence_id),
    FOREIGN KEY (occurrence_id, seat_id) REFERENCES catalog.seat(occurrence_id, id)
);
ALTER TABLE booking.seat_inventory ADD COLUMN booking_id UUID,
    ADD CHECK (hold_id IS NULL OR booking_id IS NULL),
    ADD FOREIGN KEY (booking_id, occurrence_id, seat_id)
        REFERENCES booking.booked_seat(booking_id, occurrence_id, seat_id);
