-- Caller loads one JSON document in a temporary cutover_plan(document JSONB) table.
-- Run while all source writers are stopped. This transaction never activates Inventory.
DO $$ BEGIN
 IF (SELECT count(*) FROM cutover_plan)<>1 OR (SELECT document->>'schemaVersion' FROM cutover_plan)<>'1' THEN RAISE EXCEPTION 'Invalid cutover plan'; END IF;
 PERFORM 1 FROM inventory.authority WHERE singleton FOR UPDATE;
 IF (SELECT active FROM inventory.authority WHERE singleton) OR EXISTS(SELECT 1 FROM inventory.hold) OR EXISTS(SELECT 1 FROM inventory.operation) THEN RAISE EXCEPTION 'Target must be inactive without previous live allocation work'; END IF;
 IF EXISTS(SELECT 1 FROM inventory.catalog c JOIN cutover_plan p ON TRUE CROSS JOIN LATERAL jsonb_array_elements(p.document->'catalogs') x WHERE c.occurrence_id=(x->>'occurrence_id')::uuid AND (c.version<>(x->>'version')::bigint OR c.content_hash<>x->>'content_hash')) THEN RAISE EXCEPTION 'Installed Catalog conflicts with import'; END IF;
END $$;
INSERT INTO inventory.catalog(occurrence_id,version,content_hash,snapshot)
SELECT (x->>'occurrence_id')::uuid,(x->>'version')::bigint,x->>'content_hash',x->>'snapshot'
FROM cutover_plan p CROSS JOIN LATERAL jsonb_array_elements(p.document->'catalogs') x
ON CONFLICT(occurrence_id) DO NOTHING;
INSERT INTO inventory.allocation(occurrence_id,seat_id)
SELECT c.occurrence_id,(s->>'id')::uuid FROM inventory.catalog c CROSS JOIN LATERAL jsonb_array_elements(c.snapshot::jsonb->'seats') s ON CONFLICT DO NOTHING;
INSERT INTO inventory.hold SELECT h.* FROM cutover_plan p CROSS JOIN LATERAL jsonb_populate_recordset(NULL::inventory.hold,p.document->'holds') h;
INSERT INTO inventory.hold_seat SELECT h.* FROM cutover_plan p CROSS JOIN LATERAL jsonb_populate_recordset(NULL::inventory.hold_seat,p.document->'membership') h;
INSERT INTO inventory.purchase_seat(booking_id,occurrence_id,seat_id,hold_id)
SELECT h.booking_id,s.occurrence_id,s.seat_id,h.id FROM inventory.hold h JOIN inventory.hold_seat s ON s.hold_id=h.id WHERE h.booking_id IS NOT NULL;
UPDATE inventory.allocation a SET hold_id=x.hold_id,booking_id=x.booking_id
FROM cutover_plan p CROSS JOIN LATERAL jsonb_populate_recordset(NULL::inventory.allocation,p.document->'allocations') x
WHERE a.occurrence_id=x.occurrence_id AND a.seat_id=x.seat_id;
DO $$ BEGIN
 IF (SELECT count(*) FROM inventory.hold)<>(SELECT jsonb_array_length(document->'holds') FROM cutover_plan) OR
 (SELECT count(*) FROM inventory.hold_seat)<>(SELECT jsonb_array_length(document->'membership') FROM cutover_plan) THEN RAISE EXCEPTION 'Imported membership count mismatch'; END IF;
 IF EXISTS(SELECT 1 FROM cutover_plan p CROSS JOIN LATERAL jsonb_populate_recordset(NULL::inventory.allocation,p.document->'allocations') x LEFT JOIN inventory.allocation a USING(occurrence_id,seat_id) WHERE a.seat_id IS NULL OR a.hold_id IS DISTINCT FROM x.hold_id OR a.booking_id IS DISTINCT FROM x.booking_id) THEN RAISE EXCEPTION 'Imported current allocation mismatch'; END IF;
 IF EXISTS(SELECT 1 FROM inventory.allocation a JOIN inventory.hold h ON h.booking_id=a.booking_id WHERE h.cancelled_at IS NOT NULL) THEN RAISE EXCEPTION 'Cancelled purchase owns inventory'; END IF;
END $$;
UPDATE inventory.authority SET manifest_hash=(SELECT document->>'sourceHash' FROM cutover_plan) WHERE singleton;
