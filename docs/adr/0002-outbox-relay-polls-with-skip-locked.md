# 0002. The outbox relay polls the table and claims rows with SKIP LOCKED

- Status: proposed
- Date: 2026-11-28

## Context

Increment 2 of the transactional outbox (`patterns/outbox/`) has to move events from the `outbox` table to the broker. The write side is settled: the order row and the event row commit in one transaction. The open questions are all on the read side:

- **How the relay finds new rows.** By polling the table, or by reading the database's change log.
- **How a batch is claimed.** It matters what happens when two relays run, and when a relay dies holding a batch.
- **What happens to a published row.** It can be marked or deleted.
- **What happens on a refused publish.** The relay can stop the batch there, or skip the row and carry on.

The increment as built makes these choices, so that it can run and be tested:

- It polls on an interval (`outbox.DefaultPollInterval`, 500ms).
- It claims up to `DefaultBatchSize` rows oldest-first with `SELECT ... FOR UPDATE SKIP LOCKED`, and holds that transaction open while it publishes.
- It marks rows with `published_at` and does not delete them.
- It stops at the first refused event and records `attempts` and `last_error` on that row.

These choices give at-least-once delivery, in order, for one relay. The tests show the duplicate this allows: `TestRelayCrashAfterPublishDuplicatesRatherThanLoses`.

The forces:

- The example is meant to be read. Fewer moving parts make the mechanism easier to see.
- `docker-compose.yml` runs one Postgres and one Redpanda, and increment 1 kept `make up` to a few seconds.
- Increment 3 kills processes and measures. Whatever is chosen here is what it measures.
- `broker.DefaultDeliveryTimeout` documents that a correctly configured franz-go producer can block indefinitely on an in-flight record, and nothing short of the broker coming back unblocks it. The relay inherits that.
- `seq` is an identity column, assigned at insert, not at commit. Two transactions can commit out of `seq` order, and a relay can read the later one first. Each `OrderPlaced` is about a different order, so nothing depends on their relative order today.

## Decision

<!-- Written by the maintainer. Prompts:
- Keep polling + SKIP LOCKED for this repo, or switch? If keeping, what would make you switch (a latency number, a throughput number)?
- Is holding the claim transaction open across the publish acceptable here, given the broker can block? Or should increment 3 compare it with a lease column (claimed_until)?
- Mark published rows, or delete them? Who prunes the table, and when?
- Stop at the first refusal (strict order, one bad row blocks all), or skip and continue per aggregate?
- Is insert-order `seq` good enough, given commit order can differ? At what point (several events per order) does it stop being good enough?
-->

## Alternatives considered

- **Change data capture (Debezium reading the Postgres WAL).** Lower latency, no polling load, and commit order comes for free. It adds Kafka Connect and Debezium to the compose file, plus logical replication settings, and the mechanism moves out of Go code where a reader can see it. The pattern README already lists it as the option to reach for when the poll interval is too long.
- **`LISTEN/NOTIFY` to wake the relay, with polling as the fallback.** Cuts the delay to near zero without new infrastructure. It adds a second code path that the tests must cover, and a dropped notification must still be caught by the poll, so polling stays either way.
- **Lease column (`claimed_by`, `claimed_until`) instead of holding row locks.** No transaction stays open while the broker is slow, and a dead relay's claim expires on its own. It needs a clock-based expiry and its own race tests, and a lease that expires mid-publish causes duplicates of its own.
- **Delete rows on publish instead of marking them.** The table stays small with no pruning job. It loses the record of what was sent and when, which increment 3 wants for measuring delay.
- **Skip a refused row and keep going.** One poisoned row no longer blocks the rest. Events for the same aggregate can then arrive out of order, unless the skip is done per aggregate, which needs per-key bookkeeping.
- **Single relay with an advisory lock, no SKIP LOCKED.** This is simpler to reason about and gives total order. It can't scale out, and a hung relay holds the lock until its session dies.

## Consequences

<!-- Written by the maintainer. Prompts:
- What gets easier: reading the code, running it, testing it?
- What gets harder: latency floor, long transactions under a slow broker, table growth, poison rows?
- What should increment 3 measure to test this decision?
- What would you alert on in production? (CountPending, oldest unpublished created_at, max attempts)
-->
