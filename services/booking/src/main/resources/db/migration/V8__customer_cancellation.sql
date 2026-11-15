-- Historical membership survives cancellation/resale; inventory owns current allocation.
CREATE INDEX seat_inventory_booking_idx ON booking.seat_inventory(booking_id) WHERE booking_id IS NOT NULL;
ALTER TABLE booking.booked_seat DROP CONSTRAINT booked_seat_occurrence_id_seat_id_key;
ALTER TABLE booking.checkout DROP CONSTRAINT checkout_resolution_check;
ALTER TABLE booking.checkout ADD CHECK (resolution IN ('OPEN','CONFIRMED','REFUND_REQUIRED','EXPIRED','CANCELLED'));
ALTER TABLE booking.payment_request ADD COLUMN generation BIGINT NOT NULL DEFAULT 0 CHECK (generation >= 0);
CREATE TABLE booking.cancellation (
    id UUID PRIMARY KEY,
    booking_id UUID NOT NULL UNIQUE REFERENCES booking.confirmed_booking(id),
    cancelled_at TIMESTAMPTZ NOT NULL
);
CREATE TABLE booking.cancellation_request (
    owner_id UUID NOT NULL REFERENCES auth.account(id),
    request_key VARCHAR(128) NOT NULL CHECK (request_key ~ '^[A-Za-z0-9._:-]{1,128}$'),
    booking_id UUID NOT NULL REFERENCES booking.cancellation(booking_id),
    PRIMARY KEY (owner_id, request_key)
);
