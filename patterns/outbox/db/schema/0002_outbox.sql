-- Increment 2 of the transactional-outbox example: the table that makes the
-- event part of the same transaction as the order.
--
-- A service writes the order row and one row here in a single transaction, so
-- either both exist or neither does. A relay process reads the unpublished rows
-- in seq order, publishes each one to the broker, and stamps published_at. A
-- crash anywhere in that loop leaves the row unpublished, so the relay picks it
-- up again on its next pass: the event can be delivered twice, never zero times.
--
-- Like 0001, this runs once when the Postgres data volume is first created. To
-- add it to a volume created before increment 2 without losing data:
--
--   docker compose exec -T postgres psql -U orders -d orders < db/schema/0002_outbox.sql

CREATE TABLE IF NOT EXISTS outbox (
    -- Relay order. Identity values are handed out at insert time, not commit
    -- time, so two concurrent transactions can commit out of seq order. That is
    -- harmless here because every OrderPlaced event is about a different order;
    -- see docs/adr/0002 for when it stops being harmless.
    seq          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     uuid        NOT NULL UNIQUE,
    -- The broker partition key. For OrderPlaced it is the order id.
    aggregate_id text        NOT NULL CHECK (aggregate_id <> ''),
    event_type   text        NOT NULL CHECK (event_type <> ''),
    payload      jsonb       NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    -- Failed publish attempts, and the last error, so an operator can see a row
    -- that is stuck rather than only that the backlog is growing.
    attempts     integer     NOT NULL DEFAULT 0,
    last_error   text
);

-- The relay's only query: unpublished rows, oldest first. The partial index
-- stays the size of the backlog, not the size of the table.
CREATE INDEX IF NOT EXISTS outbox_unpublished_seq_idx
    ON outbox (seq) WHERE published_at IS NULL;
