-- Load-test data for a throwaway Booking database: medium-sized events and one account per waiting customer.
-- IDs are predictable so the k6 scripts can give every purchase its own seats. Variables: events, seats, accounts.
INSERT INTO catalog.event_occurrence (id, title, venue, starts_at, currency)
SELECT ('10000000-0000-0000-0000-' || lpad(e::text, 12, '0'))::uuid,
       'Load Test Concert ' || e, 'Load Test Hall', now() + interval '90 days' + e * interval '1 hour', 'SGD'
FROM generate_series(1, :events) AS e;

INSERT INTO catalog.seat (occurrence_id, id, label, price_minor)
SELECT ('10000000-0000-0000-0000-' || lpad(e::text, 12, '0'))::uuid,
       ('20000000-0000-0000-' || lpad(e::text, 4, '0') || '-' || lpad(s::text, 12, '0'))::uuid,
       'S' || s, 5000 + 100 * (s % 7)
FROM generate_series(1, :events) AS e, generate_series(1, :seats) AS s;

-- Same synthetic password as the demo accounts; the hash is copied, so seeding does no password hashing.
INSERT INTO auth.account (id, username, password_hash)
SELECT ('30000000-0000-0000-0000-' || lpad(a::text, 12, '0'))::uuid, 'load_' || a, demo.password_hash
FROM generate_series(1, :accounts) AS a, auth.account AS demo
WHERE demo.username = 'alice';
