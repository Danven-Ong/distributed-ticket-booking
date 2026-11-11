CREATE TABLE booking.hold (
    id UUID PRIMARY KEY,
    owner_id UUID NOT NULL REFERENCES auth.account(id),
    occurrence_id UUID NOT NULL REFERENCES catalog.event_occurrence(id),
    idempotency_key VARCHAR(128) NOT NULL CHECK (idempotency_key ~ '^[A-Za-z0-9._:-]{1,128}$'),
    request_seats TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL CHECK (expires_at > created_at),
    released_at TIMESTAMPTZ,
    UNIQUE (owner_id, idempotency_key),
    UNIQUE (id, occurrence_id),
    CHECK (released_at IS NULL OR released_at >= created_at)
);

-- Immutable membership/history survives release and replacement ownership.
CREATE TABLE booking.hold_seat (
    hold_id UUID NOT NULL,
    occurrence_id UUID NOT NULL,
    seat_id UUID NOT NULL,
    PRIMARY KEY (hold_id, occurrence_id, seat_id),
    FOREIGN KEY (hold_id, occurrence_id) REFERENCES booking.hold(id, occurrence_id),
    FOREIGN KEY (occurrence_id, seat_id) REFERENCES catalog.seat(occurrence_id, id)
);

-- Exactly one current pointer per seat; expiry is read from the referenced hold.
CREATE TABLE booking.seat_inventory (
    occurrence_id UUID NOT NULL,
    seat_id UUID NOT NULL,
    hold_id UUID,
    PRIMARY KEY (occurrence_id, seat_id),
    FOREIGN KEY (occurrence_id, seat_id) REFERENCES catalog.seat(occurrence_id, id),
    FOREIGN KEY (hold_id, occurrence_id, seat_id)
        REFERENCES booking.hold_seat(hold_id, occurrence_id, seat_id)
);
CREATE INDEX seat_inventory_hold_idx ON booking.seat_inventory(hold_id) WHERE hold_id IS NOT NULL;

INSERT INTO booking.seat_inventory(occurrence_id, seat_id)
SELECT occurrence_id, id FROM catalog.seat;
