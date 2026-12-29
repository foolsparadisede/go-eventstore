-- go-eventstore schema (PostgreSQL 14 or newer). Idempotent.
CREATE TABLE IF NOT EXISTS "events" (
  "position" bigserial NOT NULL,
  "stream_type" text NOT NULL,
  "stream_id" text NOT NULL,
  "version" bigint NOT NULL,
  "type" text NOT NULL,
  "schema_version" integer NOT NULL DEFAULT 1,
  "data" jsonb NOT NULL,
  "metadata" jsonb NOT NULL,
  "occurred_at" timestamptz NOT NULL DEFAULT clock_timestamp(),
  -- Readers follow the log in commit order: (tx_id, position) for
  -- transactions older than every running one.
  "tx_id" xid8 NOT NULL DEFAULT pg_current_xact_id(),
  PRIMARY KEY ("position"),
  CONSTRAINT "events_version_check" CHECK (version > 0)
);
CREATE UNIQUE INDEX IF NOT EXISTS "events_stream_version" ON "events" ("stream_type", "stream_id", "version");
CREATE INDEX IF NOT EXISTS "events_occurred_at" ON "events" ("occurred_at");
CREATE INDEX IF NOT EXISTS "events_type" ON "events" ("type", "position");
CREATE INDEX IF NOT EXISTS "events_actor" ON "events" (((metadata -> 'actor'::text) ->> 'id'::text), "position");
CREATE INDEX IF NOT EXISTS "events_commit_order" ON "events" ("tx_id", "position");

-- The log is append-only for every role that does not own the table. The owner
-- could drop these triggers; production deployments may restrict the app role.
CREATE OR REPLACE FUNCTION "events_append_only"() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'events are append-only' USING ERRCODE = 'insufficient_privilege';
END
$$;
CREATE OR REPLACE TRIGGER "events_no_update_delete" BEFORE UPDATE OR DELETE ON "events" FOR EACH ROW EXECUTE FUNCTION "events_append_only"();
CREATE OR REPLACE TRIGGER "events_no_truncate" BEFORE TRUNCATE ON "events" FOR EACH STATEMENT EXECUTE FUNCTION "events_append_only"();
