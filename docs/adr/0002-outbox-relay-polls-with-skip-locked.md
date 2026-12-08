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

### What the code does today, beyond the choices above

- **Throughput.** The relay publishes one record at a time (`Relay.publishInOrder` calls `ProduceSync` once per event). A batch of 100 means 100 broker round trips in a row, inside one open transaction. That limits throughput more than the poll interval does.
- **The open claim transaction.** It holds row locks on the batch and one pool connection. Because the transaction has a transaction ID, it also holds back vacuum's cleanup of dead rows for as long as it stays open.
- **Hang bounds.** The relay sets no per-publish timeout. Postgres also sets no transaction limit (`idle_in_transaction_session_timeout`, or `transaction_timeout` on 17+; the compose file runs 18). A hung broker therefore keeps the claim transaction open indefinitely.
- **Pruning.** Nothing deletes published rows. The partial index keeps the relay's query proportional to the backlog, but the table grows without bound.
- **Poison rows.** A row whose payload does not decode fails every claim, and blocks every row behind it, permanently. `attempts` and `last_error` are recorded, but nothing reads them.
- **Late commits.** The relay selects by `published_at IS NULL`, not by "seq above the last one sent". When seq order and commit order differ, the earlier row is published later; it is never skipped. A stored high-water mark would skip it.
- **Ordering for a single order with several events.** Seq order matches commit order for one order only if every transaction that writes an event for it takes a lock on that order's row *before* its outbox insert. The identity value is assigned when the insert runs. `InsertOrderWithEvent` writes the order row first, which is that safe order, but nothing enforces it.
- **More than one relay.** With two or more relays, `SKIP LOCKED` breaks ordering for a single order regardless of seq. Relay A can hold an order's first event while relay B publishes its second. Stopping at the first refusal keeps order only within one relay. So strict per-order ordering needs one relay, relays partitioned by key, or change data capture.

### How much of this is tested

| Claim | Evidence |
|---|---|
| Order and event commit together or not at all | Tested against Postgres: a duplicate order, a duplicate event and a failed CHECK each leave both tables unchanged |
| Two relays claim disjoint rows | Tested against Postgres, with the two claims forced to overlap |
| A cancelled relay still records what the broker acknowledged | Tested against Postgres |
| A broker outage delays events and loses none; order holds after a refusal | Tested in memory with one relay; simulated refusals against Redpanda in the demo |
| A relay that dies after the ack duplicates rather than loses | Tested in memory, with the crash simulated by skipping the bookkeeping; no process is killed |
| A hung broker holds the claim transaction open | Not tested. Inferred from `broker.DefaultDeliveryTimeout`, measured in increment 1 |
| Delivery delay and throughput | Not measured; increment 3 |
| Seq/commit-order divergence is harmless today | Reasoned, not tested |

## Decision

Keep the relay as built: poll the table, claim the oldest unpublished rows with
`FOR UPDATE SKIP LOCKED`, publish them in order, mark them with `published_at`,
and stop the batch at the first refusal.

- **Polling over change data capture.** The point of this repo is to show the
  mechanism, and polling keeps all of it in Go code a reader can step through.
  Switch to `LISTEN/NOTIFY` (with polling kept as the fallback) or to CDC only
  if a pattern here needs delivery delay well below the poll interval.
- **Hold the claim transaction across the publish, for now.** It is the
  simplest claim to reason about and to test. Increment 3 showed what it costs
  under a slow broker; [ADR 0003](0003-bound-how-long-a-slow-broker-holds-the-relay-claim.md)
  bounds that cost rather than replacing the model with a lease.
- **Mark, don't delete.** The published rows are what the experiment measures
  delay from. Pruning is a separate job, not built here.
- **Stop at the first refusal.** Strict order matters more than throughput in
  an example about not losing events. A poison row blocking everything behind
  it is a known, documented gap, signalled by `attempts` and `last_error`.
- **Insert-order `seq` is good enough** while each order has exactly one event.
  It stops being good enough when an order can have several events written by
  transactions that don't lock the order row first, or when more than one relay
  runs and per-order order matters.

## Alternatives considered

- **Change data capture (Debezium reading the Postgres WAL).** Lower latency, no polling load, and commit order comes for free. It adds Kafka Connect and Debezium to the compose file, plus logical replication settings, and the mechanism moves out of Go code where a reader can see it. The pattern README already lists it as the option to reach for when the poll interval is too long.
- **`LISTEN/NOTIFY` to wake the relay, with polling as the fallback.** Cuts the delay to near zero without new infrastructure. It adds a second code path that the tests must cover, and a dropped notification must still be caught by the poll, so polling stays either way.
- **Lease column (`claimed_by`, `claimed_until`) instead of holding row locks.** No transaction stays open while the broker is slow, and a dead relay's claim expires on its own. It needs a clock-based expiry and its own race tests, and a lease that expires mid-publish causes duplicates of its own.
- **Delete rows on publish instead of marking them.** The table stays small with no pruning job. It loses the record of what was sent and when, which increment 3 wants for measuring delay.
- **Skip a refused row and keep going.** One poisoned row no longer blocks the rest. Events for the same aggregate can then arrive out of order, unless the skip is done per aggregate, which needs per-key bookkeeping.
- **Single relay with an advisory lock, no SKIP LOCKED.** This is simpler to reason about and gives total order. It can't scale out, and a hung relay holds the lock until its session dies.

## Consequences

Easier:

- The whole relay is one query, one loop and one bookkeeping step, and every
  path is covered by in-memory and Postgres tests.
- Scaling out is adding relays: `SKIP LOCKED` already gives disjoint claims.

Harder, as measured in increments 3 and 4 ([EXPERIMENTS.md](../../patterns/outbox/EXPERIMENTS.md)):

- **Delay has a floor set by the poll interval.** With the 500 ms default, the
  median delivery delay was about 285 to 320 ms at fail rates of 0.1% and 1%.
- **Duplicates scale with batch size and failure rate,** because a relay crash
  throws away its whole claimed batch. At a 1% crash rate, batch 10 produced
  about 470 to 530 duplicates per 10,000 orders, batch 100 about 5,900 to
  8,500, and batch 500 about 235,000 to 292,000, with delays in the tens of
  seconds. Batch size is a duplicate-and-delay trade-off, not only a
  throughput setting.
- **A slow broker holds the claim open** for as long as it stays slow. That is
  ADR 0003's subject.
- **Stopping at the first refusal makes stalls add up.** Each event the relay
  can't send holds back every row behind it, so a slow broker's cost is
  serial. Increment 4 measured it: the largest delivery delay was the number
  of hangs times the stall per hang, 10.0 s per hang with the claim
  unbounded, 5.5 s with ADR 0003's 5 s pass deadline plus the 0.5 s poll
  interval, and about 3 s with two relays. Bounding the claim shortens each
  stall; only skipping the stuck event, per aggregate, would stop them adding
  up, at the cost of strict order across aggregates. Revisit this decision if
  the worst-case delay under a slow broker matters more than that order.
- **The table grows without bound** and a poison row blocks the relay, until
  pruning and a dead-letter path exist.

What to watch in a deployment of this design: `CountPending` (the backlog),
the age of the oldest unpublished row, the maximum `attempts` on any row, and
how long each claim transaction stays open.
