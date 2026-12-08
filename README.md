# patterns-in-practice

Distributed-systems patterns as runnable code, with their failure modes
injected on purpose and the trade-offs measured.

> Status: early development. Go today; more patterns, and Java and Python
> implementations, will follow. Interfaces may change before v1.0.

## Why this exists

Pattern write-ups usually show the happy path and assert the guarantees. This
repo is for engineers deciding whether a pattern is worth its complexity: each
one is built next to the naive approach it replaces, both are failed on
purpose, and the cost of the fix is measured, not assumed.

## Patterns

Each pattern lives under `patterns/<name>/`, with its own README, Makefile and
(when it needs one) `docker-compose.yml`. Decisions that apply across a
pattern's increments are recorded as ADRs in [`docs/adr/`](docs/adr/).

| Pattern | Languages | Status |
| --- | --- | --- |
| [Transactional outbox](patterns/outbox/) | Go | Increment 4 of 4 (bounding the relay claim) built; its measurements pending. Results so far in [EXPERIMENTS.md](patterns/outbox/EXPERIMENTS.md) |

## Quickstart

Needs Go 1.26 or later and `make`. Nothing else has to be running:

```bash
git clone https://github.com/rahulndeo/patterns-in-practice.git
cd patterns-in-practice
make test                      # every pattern's unit tests, in memory
make -C patterns/outbox demo   # the dual write losing events, then reconciling
```

To run against a real Postgres and Kafka-compatible broker, you also need
Docker:

```bash
make up                 # start each pattern's services
make test-integration   # the tests that need them
make down               # stop them and delete their data
```

`make test`, `make lint`, `make vuln` and the other top-level targets fan out to
every pattern under `patterns/` that has its own Makefile. See a pattern's own
README for its specific targets.

## When not to use this

- **As a library.** Everything here lives under `internal/` and is written to
  be read, not imported. Use a maintained library or your platform's built-in
  feature instead, for example Debezium's outbox event router.
- **As a benchmark of your production setup.** The numbers come from one
  laptop, local containers and simulated failures. They show the direction and
  shape of each trade-off, not the size you will see.
- **For a pattern this repo hasn't covered yet.** Each pattern stands alone;
  there is no shared framework to extend.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security issues: see [SECURITY.md](SECURITY.md).

## License

Apache-2.0, see [LICENSE](LICENSE).
