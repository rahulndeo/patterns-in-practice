# Transactional outbox

A naive dual write — commit a row, then publish an event — can leave the two
sides permanently disagreeing, with nothing anywhere recording that an event is
owed. The transactional outbox fixes this by writing the event as a row in the
same database transaction as the business change, then relaying it from there.

This pattern is built in increments, so the problem is visible before the fix
is:

- **Increment 1 (here)** — `go/internal/naive` places an order with the dual
  write and nothing else. `naive.ErrEventLost` names the failure.
- **Increment 2** — adds the outbox table and the relay that drains it.
- **Increment 3** — fails things on purpose against both and measures the
  difference.

Decisions land in [`docs/adr/`](../../docs/adr/) at the repo root as they're
made.

## Quickstart

Nothing to install beyond Go. The demo and the whole test suite run in memory:

```bash
cd patterns/outbox
make test && make demo
```

To run the same code against a real database and broker, start the two
containers from `docker-compose.yml` first:

```bash
make up                 # Postgres + Redpanda, waits for both to be healthy
make test-integration   # the tests that skip in `make test`
make demo-real          # places orders against Postgres and the broker
make down               # stops both and deletes the data volume
```

All commands run from `patterns/outbox/`. The Go module itself lives one level
deeper, in `go/`.

## Increment 1: the naive dual write

```
                                    (1) INSERT      ┌────────────┐
                                  ───────────────▶  │  Postgres  │
                 ┌───────────────┐                  └────────────┘
  PlaceOrder ──▶ │ naive.Service │
                 └───────────────┘                  ┌────────────┐
                                  ───────────────▶  │   broker   │
                                    (2) produce     └────────────┘
```

Two writes, two systems, no atomicity between them. Everything that happens
between (1) and (2) is a window in which the order is durable and the event is
not, and `naive.ErrEventLost` is what the service returns when it lands there.

Running it on a healthy laptop proves nothing — both writes succeed and the
counts agree. The tests in `go/internal/naive` are where the window is pinned
down, by failing each write in turn and asserting what survives.

| Package | What it is |
| --- | --- |
| `go/internal/order` | The `Order` aggregate and the `OrderPlaced` event |
| `go/internal/naive` | The dual write, and the defect it cannot avoid |
| `go/internal/postgres` | The orders table, schema in `db/schema` |
| `go/internal/broker` | A synchronous Kafka producer |
| `go/internal/memory` | In-memory store and publisher, so everything runs after a clone |
| `go/cmd/naive-dual-write` | Places orders and reports whether the two sides still agree |

## When not to use this

<!-- Be honest: the cases where a simpler tool or a different approach is better. -->
