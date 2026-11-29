# Transactional outbox

## Before you read this

A few terms show up below without introduction. Short definitions, each tied
to where it actually shows up in this repo:

**Why a simple write isn't simple**
- **Dual write problem** — two separate systems can't be updated in one
  atomic step; there's no transaction spanning both.
- **Atomicity** — "all or nothing" for a set of writes. Postgres gives this
  for free *within itself* — that's what the outbox exploits.
- **Eventual consistency** — the database and the broker agree *eventually*,
  not instantly.

**Delivery vocabulary**
- **At-least-once delivery** — an event arrives one or more times, never
  zero.
- **Idempotent consumer** — the downstream reader's job: handle the same
  `event_id` twice without double-acting on it.
- **Idempotent producer** — the broker client's own job: it won't fail a
  record already in flight, since it can't know if the broker got it. This is
  why a hung broker can't be timed out of; see `broker.DefaultDeliveryTimeout`.
- **Partition key** — decides which events must stay in order relative to
  each other (here: the order ID).
- **Acks / replication** — how many replicas must confirm before a write
  counts as done. Stronger means safer and slower, and removes the option to
  give up early.

**Database mechanics**
- **Row lock (`FOR UPDATE`)** — "mine until I commit." Stops two relays from
  grabbing the same row.
- **`SKIP LOCKED`** — instead of waiting on a locked row, skip it and take
  the next. Turns locking into automatic work-splitting.
- **Insert order ≠ commit order** — two transactions can finish in a
  different order than they started, which is why a sequence number alone
  isn't always a reliable ordering signal.
- **Partial index** — an index covering only rows matching a condition (here:
  unpublished ones), so it stays small regardless of table size.
- **WAL (write-ahead log)** — Postgres's own change log. What change-data-
  capture tools read instead of polling a table.

**This pattern's own parts**
- **Relay** — the background process draining the outbox table into the
  broker.
- **Polling vs. CDC** — asking "anything new?" on a timer, vs. reacting
  instantly to the WAL.
- **Backlog** — rows waiting, unpublished. The number to alert on.
- **Lease** (not built here) — a time-based claim (`claimed_until`) instead
  of holding a database lock.
- **Dead-letter** (not built here) — where a row that can never succeed
  should go, instead of blocking everything behind it.

## Section 1 — What and why
  
  ### The problem

  A service saves an order, then sends an OrderPlaced message so that other services can react to it. This happens in two different steps. If the service crashes during this process, the order will be saved but there will be no OrderPlaced message, and nobody will register that this step failed.

  ### The solution

  Save the message in the same place and in the same transactional steps as the order is saved. Either the order and the message will be saved or neither of them. Some other process will get the messages from this storage and send them. In case of failure this process will start from where it left off previously.

  ### Trade-offs

  - Messages are delivered a bit later than they might be.
  - There is a chance that the message will be delivered twice. Any consumer of the message needs to be able to deal with that safely.
  - Another process needs to be running and watched.

  | Option | What could go wrong | Should this option be used? |
  |---|---|---|
  | Save, then send | Lost message | No, this is the problem we're trying to solve |
  | Send, then save | Message delivered for an order that didn't get saved | No |
  | Transaction spanning both systems | Slow and complicated to implement | Rarely |
  | Outbox, using polling | Messages delivered later, never lost | Start here |
  | Outbox, reading the database's change log | Messages delivered faster; needs Debezium | When the polling interval is too long |
  | Don't deliver the message at all | Lost message | Only if losing it isn't a problem |

  ### Where this comes from

  <!-- TODO (Rahul): why this pattern, not just our own argument for it —
  the industry rationale, where it's named/catalogued, and real adoption.
  Outline to write from:
    1. Why this exists — tie back to naive.ErrEventLost specifically.
    2. How the industry names/catalogs this: microservices.io's own framing
       of the dual-write problem; Debezium's Outbox Event Router as
       shipped, versioned tooling, not just a blog idea.
    3. Where it's actually been used: Zapier ran an outbox in front of
       Kafka for availability, not just correctness, then moved off it
       later — worth saying why. Clear Street rejected two-phase commit
       for this instead (a fintech company; your call whether to name
       them given the repo's domain rule).
    4. When it earns its complexity vs. when it's overkill: tie back to
       whether naive-dual-write's own example even has a real downstream
       consumer.
  Only cite claims that were actually verified by opening the source, not
  aggregated from search summaries. -->

  ### Use this solution when
    There is a transaction splitting into two systems (order saved in DB, message sent to a broker);
    message loss results in some real problem that noone could observe (an unshipped order, for example);
    and receiving side is able to handle the delay and duplicate message;
  
  ### Do not use it when
    Both systems live inside a single DB
    sometimes losing a message is OK
    noone uses the message at all
    receiving side can't consume same message twice
    next step has to finish before we can reply to the initial caller.

This pattern is built in increments, so the problem is visible before the fix
is:

- **Increment 1** — `go/internal/naive` places an order with the dual
  write and nothing else. `naive.ErrEventLost` names the failure.
- **Increment 2 (here)** — `go/internal/outbox` adds the outbox table and the
  relay that drains it.
- **Increment 3** — `go/cmd/experiment` fails things on purpose against both
  and measures the difference. See [EXPERIMENTS.md](EXPERIMENTS.md).

Decisions land in [`docs/adr/`](../../docs/adr/) at the repo root as they're
made.


## Section 2 — How this repo proves it

### Plan

Each step is built separately, so you can see the problem before the fix.

| Step | Adds | Shows | Status |
|---|---|---|---|
| 1 | Save, then send | A message can be lost | Done |
| 2 | The outbox | The message is no longer lost | Done |
| 3 | Forced failures against both | How often each loses messages, and what the fix costs | Built; not yet run ([EXPERIMENTS.md](EXPERIMENTS.md)) |

Design decisions are in [docs/adr/](../../docs/adr).

### Step 1: save, then send

```
                                    (1) save        ┌────────────┐
                                  ───────────────▶  │  Postgres  │
                 ┌───────────────┐                  └────────────┘
  PlaceOrder ──▶ │ naive.Service │
                 └───────────────┘                  ┌────────────┐
                                  ───────────────▶  │   broker   │
                                    (2) send        └────────────┘
```

If anything fails after (1) and before (2), the order is saved but the message is never sent. The service returns `naive.ErrEventLost` when this happens.

| Package | Contains |
|---|---|
| `go/internal/order` | The order and the `OrderPlaced` message |
| `go/internal/naive` | Save, then send |
| `go/internal/postgres` | The orders table (schema in `db/schema`) |
| `go/internal/broker` | Sends messages to Kafka |
| `go/internal/memory` | In-memory versions, so it runs with no setup |
| `go/cmd/naive-dual-write` | Places orders and checks that both sides match |

### Step 2: the outbox

```
                                 one transaction    ┌──────────────────┐
                 ┌────────────────┐  ───────────▶   │ Postgres         │
  PlaceOrder ──▶ │ outbox.Service │                 │  orders + outbox │
                 └────────────────┘                 └────────┬─────────┘
                                                             │ (1) claim oldest unpublished
                                                    ┌────────▼─────────┐
                                                    │   outbox.Relay   │
                                                    └────────┬─────────┘
                                                             │ (2) send, then mark published
                                                    ┌────────▼─────────┐
                                                    │      broker      │
                                                    └──────────────────┘
```

`PlaceOrder` writes the order and its message in one transaction and never talks to the broker. The relay claims unpublished rows oldest first (`FOR UPDATE SKIP LOCKED`, so a second relay takes different rows), sends them in order, and marks the ones the broker acknowledged. It stops at the first refusal so that later messages never overtake earlier ones.

| Package | Adds |
|---|---|
| `go/internal/outbox` | `Service` (the write side) and `Relay` (the polling loop) |
| `go/internal/postgres` | `InsertOrderWithEvent`, `ProcessPending` and the `outbox` table (`db/schema/0002_outbox.sql`) |
| `go/internal/memory` | The same, in memory |
| `go/cmd/outbox-relay` | Places orders, refuses the first few sends on purpose, and checks that both sides match |

The tests in `go/internal/outbox` make the same steps fail as in step 1, plus the one the outbox introduces:

| Step that fails | Result |
|---|---|
| Save | No order and no message. Nothing is wrong. |
| Send | The message waits in the outbox and goes out on a later pass. Nothing is lost. |
| Relay dies after a send, before marking it | The message is sent again. **This is the cost: a duplicate, never a gap.** |

The Postgres tests check the same things against a real database: that the transaction really covers both rows, that two relays never claim the same row, and that a relay cancelled mid-batch still records what the broker acknowledged. Each test runs in a throwaway schema, so nothing left behind by `make demo-real` gets in the way.

The trade-offs, and the alternatives to polling, are in [ADR 0002](../../docs/adr/0002-outbox-relay-polls-with-skip-locked.md).

### You need

- Go <!-- TODO: version --> and `make`
- Docker, only if you want to use a real database and broker

### How the failure is shown

When nothing fails, both sides match and you see no problem. So the tests in `go/internal/naive` make each step fail on purpose:

| Step that fails | Result |
|---|---|
| Save | No order and no message. Nothing is wrong. |
| Send | The order is saved but the message is lost. **This is the bug.** |

### Run it

From `patterns/outbox/`:

```sh
make test          # runs the tests, including the forced failures
make demo          # step 1: places orders and checks that both sides match
make demo-outbox   # step 2: the same, through the outbox, with the first sends refused
```

To use a real database and broker:

```sh
make up                 # start Postgres and Redpanda
make schema             # add tables a volume from an earlier step is missing; keeps data
make test-integration   # run the tests that need them
make demo-real          # run the step 1 demo against them
make demo-outbox-real   # run the step 2 demo against them
make down               # stop them and delete their data
```

To measure step 3 (needs `make up schema`; each run appends a row to `results/results.csv`, which is tracked):

```sh
make experiment         # one run; MODE, ORDERS, FAIL_RATE, BATCH, SEED override it
make experiment-all     # the full sweep; slow
```

[EXPERIMENTS.md](EXPERIMENTS.md) explains what each mode's injected failure is, how lost, ghost and duplicate events and the delay are measured, and the CSV columns.

### What step 1 proves

- A message can be lost after the order is saved.
- When that happens, nothing records that a message is missing.

### What step 1 doesn't prove yet

- **A crash.** The tests return an error, and the service could still retry after an error. After a crash, there is nothing left running to retry. <!-- remove if the tests cover a crash -->
- **Send first, then save.** `naive.SendThenSaveService` swaps the two writes; its tests show the failure becomes `naive.ErrGhostEvent`, an event for an order that was never saved. Step 3 measures how often.
- **A send that may have worked.** A real broker can time out even though it received the message.
- **How often messages are lost, and whether the fix works.** Steps 2 and 3 cover this.

### What step 2 proves

- The order and its message are saved together or not at all, checked against a real Postgres.
- A broker that refuses messages delays them; it doesn't lose them, and it doesn't fail the order.
- A relay that dies after sending sends the message again. Consumers must use `event_id` to ignore duplicates.

### What step 2 doesn't prove yet

- **A real crash.** The tests stand in for one by ending a relay pass early. Step 3 kills processes.
- **Speed.** How much the poll interval and the open transaction cost isn't measured yet. Step 3 measures it.
- **A broker that hangs.** A send that never returns holds the relay's transaction and row locks open. See `broker.DefaultDeliveryTimeout`. Step 3's `outbox-hang` mode measures it, and `naive-hang` measures the same slow broker against step 1, where it blocks the caller instead ([EXPERIMENTS.md](EXPERIMENTS.md)).
- **Consumers ignoring duplicates.** There is no consumer in this repo yet.
- **A message that can never be sent.** One bad row stops the relay at that row, and every message behind it waits. Nothing moves it aside yet.
- **More than one relay, in order.** Two relays never send the same row, but they can send one order's messages out of order. This only becomes a problem once an order has more than one message.
- **Cleaning up.** Sent rows stay in the outbox table, and nothing deletes them.
- **Sending faster.** The relay sends one message at a time and waits for each one. Batching the sends isn't tried yet.


## Section 3 — What happens at scale

Increment 3 will measure some of this directly. Until then, here's the trade
this pattern makes as load grows — it doesn't remove cost, it relocates it.

| Lever | Buys you | Costs you | Side |
|---|---|---|---|
| More relay instances | More throughput draining the backlog | Nothing — this is what `SKIP LOCKED` is for | Database |
| Shard the outbox by aggregate ID | Scales writes too, not just reads | No single "oldest unpublished row" view anymore; aggregating across shards | Database |
| Partition the outbox by time | Cheap pruning — drop a partition instead of deleting rows one at a time | Doesn't help throughput; still one primary | Database |
| Bigger relay batch size | Fewer, more efficient transactions | A hung publish stalls more rows at once | Database |
| More Kafka partitions | More downstream parallelism | Only helps if the partition key spreads load evenly | Broker |
| Higher replication factor | Survives a broker node dying | Slower per publish; removes the "fail fast" option entirely | Broker |
| Broker goes down | Nothing is lost | The outbox table grows for as long as it's down — no cap today | Broker |

The dual write's cost was silent data loss. The outbox's cost is a second
process to run, storage that grows when the broker can't keep up, and a
sharding boundary that has to match the same aggregate your ordering
guarantees already depend on.
