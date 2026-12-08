# Changelog

All notable changes to this project are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow [Semantic Versioning](https://semver.org/).

## [Unreleased]

### Changed

- ADR 0002: Consequences now cover the increment 4 finding that stalls add up
  across hangs, because the relay stops at the first refusal.
- Experiment: a relay hang error no longer repeats the event id the relay
  already adds.

## [0.1.3] - 2026-12-08

### Added

- Transactional outbox, increment 4: bounds on how long a slow broker can hold
  the relay's claim (ADR 0003).
  - `outbox.WithPassTimeout` and `outbox.DefaultPassTimeout` (5s): a deadline
    on each relay pass.
  - `postgres.WithRelayIdleTimeout` and `postgres.DefaultRelayIdleTimeout`
    (60s): `idle_in_transaction_session_timeout` on each claim transaction,
    set for that transaction only.
  - Experiment flags `-pass-timeout` and `-relay-idle-timeout`, CSV columns
    `pass_timeout_ms` and `relay_idle_timeout_ms`, and `make
    experiment-timeouts`, which writes `results/increment-4.csv`.
  - `results/increment-4.csv`: 12 runs over seeds 1 to 3, summarised in
    EXPERIMENTS.md.
- EXPERIMENTS.md: "What the results show" for increment 3.
- ADRs 0002 and 0003: Decision and Consequences drafted, still proposed.

### Changed

- `make experiment` appends to `$(RESULTS)`, by default
  `results/scratch.csv`. `results/results.csv` is frozen as the increment 3
  record, and the experiment refuses to append to a results file whose header
  differs from its own.
- A relay built with `outbox.NewRelay` now has a 5s pass deadline by default,
  and a store from `postgres.Open` sets a 60s idle timeout on each claim. Pass
  `WithPassTimeout(0)` or `WithRelayIdleTimeout(0)` for the earlier, unbounded
  behaviour. The experiment sets neither unless asked, so increment 3's runs
  reproduce as they were.

## [0.1.2] - 2026-12-07

### Added

- CI job that runs the integration tests against Postgres and Redpanda, and a
  `govulncheck` step (`make vuln`).
- `docs/adr/0003`: bounding how long a slow broker can hold the relay's claim.
  Proposed; Decision and Consequences left to the maintainer.
- `scripts/prepublish_check.sh`: checks for secrets, large or binary files and
  required project files before a release.

### Changed

- Root README: filled in why the repo exists, a quickstart and when not to use
  it; the tagline now matches the code (Go only, so far).
- Outbox README: fixed lists that rendered as code blocks, removed stale
  "increment 3 will…" text, stated the Go version, replaced a placeholder with sourced
  background, and corrected the claim that step 3 kills processes (it
  simulates the crash in one process).
- Contributor tooling files (`.claude/`, `CLAUDE.md`) are no longer tracked.

## [0.1.0] - 2026-11-29

### Added

- Transactional outbox, increment 3: failure-injection and broker-hang
  experiments.
  - `go/cmd/experiment` and `go/internal/experiment`: modes `save-then-send`,
    `send-then-save`, `outbox`, `naive-hang` and `outbox-hang`; a seeded
    failure injector; and a reconciler that counts lost, ghost and duplicate
    events against what a consumer received.
  - `results/results.csv`: 57 runs over seeds 1 to 3, summarised in
    `EXPERIMENTS.md`.
  - `make experiment` and `make experiment-all`, with `PLACE_TIMEOUT` for a
    caller with a request deadline.
  - `naive.SendThenSaveService` moved into `go/internal/naive`.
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

[Unreleased]: https://github.com/rahulndeo/patterns-in-practice/compare/v0.1.3...HEAD
[0.1.3]: https://github.com/rahulndeo/patterns-in-practice/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/rahulndeo/patterns-in-practice/compare/v0.1.0...v0.1.2
[0.1.0]: https://github.com/rahulndeo/patterns-in-practice/releases/tag/v0.1.0
