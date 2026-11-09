CREATE TABLE catalog.event_occurrence (
    id UUID PRIMARY KEY,
    title TEXT NOT NULL CHECK (length(trim(title)) BETWEEN 1 AND 200),
    venue TEXT NOT NULL CHECK (length(trim(venue)) BETWEEN 1 AND 200),
    starts_at TIMESTAMPTZ NOT NULL,
    currency VARCHAR(3) NOT NULL CHECK (currency = 'SGD')
);

CREATE INDEX event_occurrence_starts_at_idx ON catalog.event_occurrence (starts_at, id);

-- Seat identity is scoped to one performance. Live allocation belongs to booking.
CREATE TABLE catalog.seat (
    occurrence_id UUID NOT NULL REFERENCES catalog.event_occurrence (id),
    id UUID NOT NULL,
    label VARCHAR(20) NOT NULL CHECK (length(trim(label)) > 0),
    price_minor BIGINT NOT NULL CHECK (price_minor >= 0),
    PRIMARY KEY (occurrence_id, id),
    UNIQUE (occurrence_id, label)
);
