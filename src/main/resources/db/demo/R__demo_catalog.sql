-- Explicit opt-in demo data. Never change or delete existing catalog data.
INSERT INTO catalog.event_occurrence (id, title, venue, starts_at, currency)
VALUES ('00000000-0000-0000-0000-000000000001', 'Demo Concert',
        'Demo Hall, Singapore', '2027-12-20 19:00:00+08', 'SGD')
ON CONFLICT DO NOTHING;

INSERT INTO catalog.seat (occurrence_id, id, label, price_minor)
SELECT '00000000-0000-0000-0000-000000000001'::uuid,
       ('00000000-0000-0000-0001-' || lpad(n::text, 12, '0'))::uuid,
       'A' || n, 10000
FROM generate_series(1, 6) AS n
ON CONFLICT DO NOTHING;
