# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Initial project structure.
- A `patterns/<name>/` layout, anticipating more patterns and more languages
  than one. The root `Makefile` fans `test`, `lint`, `build` and the rest out
  to every pattern that has its own Makefile; a root `go.work` keeps each
  pattern's Go module discoverable to tooling without a shared `go.mod`.
- Transactional outbox, increment 1: the naive dual-write baseline, under
  `patterns/outbox/`.
  - `go/internal/order`: the `Order` aggregate and the `OrderPlaced` event.
  - `go/internal/naive`: places an order by committing the row and then
    publishing the event, with `ErrEventLost` naming the divergence that
    leaves behind.
  - `go/internal/postgres` and `go/internal/broker`: the real store and a
    synchronous Kafka producer; their tests skip unless `PATTERNS_PG_DSN` and
    `PATTERNS_KAFKA_BROKERS` are set.
  - `go/internal/memory`: in-memory store and publisher, so the demo and the
    default test suite need nothing running.
  - `go/cmd/naive-dual-write`: places orders and reports whether the database
    and the broker still agree.
  - `db/schema/0001_orders.sql` and `docker-compose.yml`: the orders table, and
    Postgres plus Redpanda for running it all for real.
  - `make up`, `make down`, `make demo`, `make demo-real`, `make test-integration`,
    run from `patterns/outbox/`.
- Transactional outbox, increment 2: the outbox table and the relay that drains it.
  - `db/schema/0002_outbox.sql`: the `outbox` table, with a partial index on
    unpublished rows and `attempts`/`last_error` for a row that is stuck.
  - `go/internal/outbox`: `Service`, which commits an order and its
    `OrderPlaced` event in one transaction, and `Relay`, which claims pending
    events oldest first, publishes them in order, and stops at the first refusal.
  - `go/internal/postgres`: `InsertOrderWithEvent`, `ProcessPending` (claims with
    `FOR UPDATE SKIP LOCKED`) and `CountPending`. Integration tests run each case
    in a throwaway schema built from `db/schema`.
  - `go/internal/memory`: the same outbox, in memory.
  - `go/cmd/outbox-relay`: places orders through the outbox while a simulated
    outage refuses the first few publishes, and shows the counts still match.
  - `make schema`, `make demo-outbox`, `make demo-outbox-real`.
  - `docs/adr/0002`: proposed, Decision and Consequences left to the maintainer.

### Changed

- Replaced the placeholder root `main.go` with `patterns/outbox/go/cmd/naive-dual-write`.
- Each pattern's Go module is independent; the outbox one is
  `.../patterns-in-practice/patterns/outbox/go`, on the `go 1.26` directive
  franz-go v1.22 requires.
