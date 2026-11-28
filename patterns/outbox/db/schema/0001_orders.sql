-- Increment 1 of the transactional-outbox example: the one business table a
-- service starts with, before anyone has thought about how its events get out.
--
-- docker-compose.yml mounts this directory into the Postgres container's init
-- directory, so the file runs once, when the data volume is first created. To
-- re-run it after editing, recreate the volume: `make down && make up`.
--
-- Increment 2 adds the outbox table alongside this one, as 0002.

CREATE TABLE IF NOT EXISTS orders (
    id          uuid        PRIMARY KEY,
    customer_id text        NOT NULL CHECK (customer_id <> ''),
    sku         text        NOT NULL CHECK (sku <> ''),
    quantity    integer     NOT NULL CHECK (quantity > 0),
    status      text        NOT NULL DEFAULT 'placed',
    placed_at   timestamptz NOT NULL
);

-- Fulfilment looks up a customer's recent orders; nothing else queries this
-- table in increment 1.
CREATE INDEX IF NOT EXISTS orders_customer_id_placed_at_idx
    ON orders (customer_id, placed_at DESC);
