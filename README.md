# patterns-in-practice

Design patterns in Java, Python and Go, with the trade-offs measured

> Status: early development. Interfaces may change before v1.0.

## Why this exists

<!-- Two lines: the problem, and who has it. -->

## Patterns

Each pattern lives under `patterns/<name>/`, with its own README, Makefile and
(when it needs one) `docker-compose.yml`. Decisions that apply across a
pattern's increments are recorded as ADRs in [`docs/adr/`](docs/adr/).

| Pattern | Languages | Status |
| --- | --- | --- |
| [Transactional outbox](patterns/outbox/) | Go | Increment 1 of 3 |

## Quickstart

<!-- From clone to a working result in under 60 seconds. -->

```bash
git clone https://github.com/rahulndeo/patterns-in-practice.git
cd patterns-in-practice
make test
```

`make test`, `make lint` and the other top-level targets fan out to every
pattern under `patterns/` that has its own Makefile. See a pattern's own
README for what `make demo`, `make up` and friends do for it specifically.

## When not to use this

<!-- Be honest: the cases where a simpler tool or a different approach is better. -->

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security issues: see [SECURITY.md](SECURITY.md).

## License

Apache-2.0, see [LICENSE](LICENSE).
