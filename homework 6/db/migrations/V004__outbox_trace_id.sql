ALTER TABLE outbox ADD COLUMN trace_id TEXT NOT NULL DEFAULT gen_random_uuid()::text;
