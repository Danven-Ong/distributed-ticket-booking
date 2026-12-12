-- Trace context for durable messaging (forward-only, additive). Each row stores the W3C traceparent of the span
-- that wrote it, so whatever later publishes, replays or drains the row can start a new trace linked to it. Nullable:
-- rows written before this migration, or with tracing off, carry none and are processed unchanged. Previous binaries
-- ignore the columns. Diagnostic only; never a business identity.
ALTER TABLE messaging.outbox ADD COLUMN trace_parent VARCHAR(55);
ALTER TABLE messaging.quarantine ADD COLUMN trace_parent VARCHAR(55);
ALTER TABLE messaging.parked_message ADD COLUMN trace_parent VARCHAR(55);
