ALTER TABLE outbox ADD COLUMN trace_id TEXT;
UPDATE outbox SET trace_id = event_id::text WHERE trace_id IS NULL;
ALTER TABLE outbox ALTER COLUMN trace_id SET DEFAULT gen_random_uuid()::text;
ALTER TABLE outbox ALTER COLUMN trace_id SET NOT NULL;
