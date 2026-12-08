# Failure-injection experiment

## Purpose

Steps 1 and 2 show, one failure at a time, that the dual write can lose an
event and the outbox cannot. This experiment counts it. It places thousands of
orders against the real Postgres and Redpanda from `docker-compose.yml`, fails
each way of placing an order at its worst point at a chosen rate, and then
compares what the database committed with what a consumer actually received.

It answers three questions:

- How often does each approach leave the database and the broker disagreeing,
  and in which direction?
- What does the outbox cost instead: how many duplicate deliveries, and how
  much later does an event arrive after its order commits?
- What happens when the broker is slow to acknowledge instead of failing? For
  the dual write, a customer's PlaceOrder call waits. For today's relay, the
  claim transaction stays open. The second is the input to question 2 in the
  Decision prompts of
  [ADR 0002](../../docs/adr/0002-outbox-relay-polls-with-skip-locked.md):
  hold the claim transaction across the publish, or move to a lease.

The code is `go/cmd/experiment` (wiring to Postgres and Redpanda) and
`go/internal/experiment` (the failure injector, the modes and the reconciler,
unit-tested with in-memory fakes). The two dual-write services it drives,
`naive.Service` and `naive.SendThenSaveService`, live in `go/internal/naive`.

## The modes and what is failed

The first three modes each have two writes. The experiment fails each in the
gap between them, where one write has happened and the other has not. The two
hang modes slow the broker down instead; they are described in their own
section below.

| Mode | Writes, in order | Injected failure | What it leaves behind |
|---|---|---|---|
| `save-then-send` | commit the order, then publish (`naive.Service`) | after the commit, before the publish: the event never leaves the process, and nothing retries it | a **lost** event: a committed order no consumer hears about |
| `send-then-save` | publish, then commit the order (`naive.SendThenSaveService`) | after the broker acknowledges the event, the commit fails | a **ghost** event: consumers act on an order that does not exist |
| `naive-hang` | as `save-then-send` | the broker is slow to acknowledge: the publish waits `-hang`, after the commit, inside `PlaceOrder`, then goes through | **a blocked caller**: the order is committed and `PlaceOrder` does not return for the whole hang. The event is lost only if a deadline (`-place-timeout`) ends the wait first |
| `outbox` | commit order and event together (`outbox.Service`); the relay publishes later (`outbox.Relay`) | the relay dies after the broker acknowledges an event and before it records that it did; a new relay starts straight away | **duplicates**: the restarted relay sends the dead relay's whole batch again |
| `outbox-hang` | as `outbox` | the broker is slow to acknowledge: a relay publish waits `-hang`, then goes through | **a held claim**: the relay's transaction and row locks stay open for the whole hang, and everything behind them waits |

How each failure is produced:

- **save-then-send.** A wrapper around the publisher returns an injected error
  instead of publishing. `naive.Service` has already committed, returns
  `naive.ErrEventLost`, and the run moves on to the next order without
  retrying, as a crashed process would.
- **send-then-save.** A wrapper around the store refuses the order write after
  the publish has been acknowledged. The effect is the same as a commit that
  fails: no row. `naive.SendThenSaveService` returns `naive.ErrGhostEvent`.
- **outbox.** A wrapper around the relay's publisher panics just after an ack.
  The panic unwinds through `postgres.Store.ProcessPending`, whose deferred
  rollback runs, as Postgres would roll back a transaction whose connection
  vanished, so none of the batch is marked published. A plain error or a
  cancelled context would not do: `ProcessPending` deliberately records what
  the broker acknowledged even then. The run recovers the panic, starts a fresh
  `outbox.Relay`, and carries on.
- **naive-hang and outbox-hang.** See [the broker-hang scenarios](#the-broker-hang-scenarios-naive-hang-and-outbox-hang).

### How failures are counted

Failures are drawn **per publish**. `-fail-rate` is the probability that one
publish, as it reaches the mode's injection point, fails there.

- In the naive modes each order makes exactly one publish, so this is also a
  per-order rate.
- In the outbox modes it is per *relay* publish, and a relay publishes a batch
  as a run of single publishes inside one claim transaction. So the chance that
  a batch is hit at least once grows with the batch size: 1 − (1 − rate)^batch.
  - In `outbox`, one crash anywhere in a batch throws away the whole batch's
    progress, so a larger batch both crashes more often and replays more events
    each time. A batch only commits if none of its publishes fails, which at a
    high rate and a large batch can take many attempts.
  - In `outbox-hang`, a batch that takes several hangs holds its claim for all
    of them added together.

`-seed` fixes the injector's sequence of fail/no-fail draws. The naive modes
place orders one at a time, so the same seed fails the same order numbers on
every run. In the outbox modes the relay runs alongside the writes, so which
events share a batch depends on timing. The same seed gives the same draw
sequence, but the duplicate count, and which batch a hang lands in, can differ
slightly between runs. `make experiment-all` therefore repeats every
configuration with three seeds.

## The broker-hang scenarios (`naive-hang` and `outbox-hang`)

### What the hang is

The hang is a **simulated slow acknowledgement**. It is injected in a wrapper
*before* the franz-go client is asked to produce. The wrapper waits `-hang` (or
until its context is done) and then hands the event to the client, which
publishes it normally.

It is **not** a record stuck in flight inside the client, the case
`broker.DefaultDeliveryTimeout` describes, where the client has already sent
the record and will not give up on it. That case would need the broker paused
for real mid-run, and it is not one of these modes. Because the hang sits
outside the client, the client's delivery timeout never applies to it.

The draw uses the same injector, the same seeded `-fail-rate` and the same
injection point (`DuringPublish`) in both modes. Only the publisher it sits in
differs: the request path's in `naive-hang`, the relay's in `outbox-hang`.

### What bounded a slow publish in increment 3

Increment 4 adds two bounds on the relay's side ([below](#increment-4-bounding-the-claim)).
In increment 3, and in any run that leaves them unset, nothing in either write
path bounds a publish except the caller's context:

- `naive.Service.PlaceOrder` sets no deadline of its own, so a caller waits for
  as long as the broker takes, with the order already committed.
- `outbox.Relay` sets no per-publish or per-pass deadline; it passes its
  context straight through to `Publisher.Publish`.
- `postgres.Store.ProcessPending` holds the claim transaction (`FOR UPDATE SKIP
  LOCKED`) open across the whole `publish` call. Its only timeout,
  `bookkeepingTimeout`, covers the writes after the publish returns.
- Postgres's session timeouts, `idle_in_transaction_session_timeout`,
  `transaction_timeout`, `statement_timeout` and `lock_timeout`, are **all off
  (0) by default**, and `docker-compose.yml` does not set them. The claim
  transaction is idle in transaction while the relay waits on the broker, so
  `idle_in_transaction_session_timeout` would end it if it were set.
- `broker.DefaultDeliveryTimeout` (10s) is the client's own bound. Its doc
  comment explains why it does not hold for a record already in flight. It does
  not apply to the simulated hang either, as above.

So there is no timeout for a hang to exceed. In `outbox-hang` a hang of any
length holds the claim for its full length; then the publish succeeds, the
batch is marked, and nothing is lost or duplicated. In `naive-hang` the caller
waits the full hang; then the event goes out and nothing is lost.

The only thing that ends a hang early is the context:

- **`naive-hang` with `-place-timeout`** sets a deadline on each `PlaceOrder`,
  the way a request handler might. A hang longer than it is cut short, and the
  order stays committed with its event never sent: a **lost** event, counted as
  usual. The default, 0, sets no deadline, matching the service itself.
  `experiment-all` uses the default.
- **The run's own `-timeout`** ending mid-hang stops the run with an error. A run
  that did not finish is not written as a result.
- In `outbox-hang`, a cancelled relay records the events the broker had already
  acknowledged and a failed attempt on the hung one, and that event goes out on
  a later pass. The unit tests cover that path; the experiment does not set out
  to produce it.

### What the scenarios isolate

`naive-hang` isolates what a slow broker costs the request path of the dual
write:

- **How long one caller can be kept waiting** (`max_place_order_ms`), measured
  around each `PlaceOrder` call.
- **How many calls were blocked** (`hangs`). Each order makes one publish, so
  each hang blocks one call.
- **Whether anything is lost** (`lost`): only if `-place-timeout` cuts a hang
  short.

`outbox-hang` isolates the cost of holding the claim transaction across the
publish:

- **How long one claim is held** (`max_claim_ms`), from just before the claim
  to just after its commit or rollback. That is also how long its row locks and
  pool connection are held.
- **How far the hang spreads** into delivery delay (`p99_ms`, `max_delay_ms`).
  Every row in the hung batch waits, and with one relay so does every row
  behind it.
- **Whether a second relay helps** (`-relays 2`). With `SKIP LOCKED` a second
  relay skips the rows the hung one holds and keeps draining newer rows. Two
  relays share one publisher, store and injector, and each is restarted on its
  own if it crashes.
- `max_place_order_ms` is reported here too. The outbox's `PlaceOrder` never
  waits on the broker, so it gives the comparison with `naive-hang`.

Neither scenario models a lease (`claimed_until`); that is out of scope for
this increment.

## How it is measured

- **Isolation.** Every run creates its own Postgres schema (`exp_<run id>`)
  with the tables from `db/schema`, and its own topic
  (`experiment.orders.placed.<run id>`), created with one partition before the
  run starts. Nothing left by a demo or an earlier run is counted. Both are
  dropped at the end unless `-keep` is passed.
- **Consumer.** A consumer reads the topic from the start, from before the
  first write, and stamps each record with the time it was received.
- **Committed orders.** Read back from the run's `orders` table after the run.
  The commit time of each is taken in-process, when its insert returned.
- **Waiting.** After the last write (and, for the outbox modes, once the
  outbox is empty), the run waits until the consumer has received as many
  records as the broker acknowledged, or `-consume-timeout` passes.
- **Reconciliation** (`experiment.Reconcile`) matches events to orders by
  `order_id` and deduplicates by `event_id`, the way an idempotent consumer
  would:
  - **lost**: committed orders with no delivery.
  - **ghost**: distinct events whose order was never committed.
  - **duplicate**: extra deliveries of an event already received. An event
    received three times counts two.
- **Delay**: for each committed order that was delivered, the time from its
  commit to the first delivery of its event. p50 and p99 use the nearest-rank
  method (`experiment.Percentile`). Commit and receipt times come from the
  same process and clock. A **negative** delay means the event reached the
  consumer before the order committed, which `send-then-save` makes possible.
  `max_delay_ms` is the largest sample.
- **PlaceOrder time** (all modes): every `PlaceOrder` call is timed from just
  before to just after, and the longest is reported.
- **Claim time** (outbox modes): every relay pass is timed around
  `ProcessPending`, crashes included, and the longest is reported.

### Limits to keep in mind when reading results

- Nothing is killed at the OS level. The crash is simulated inside one process.
  The outbox's crash is faithful to what the database sees (the claim
  transaction rolls back). But a real restart takes longer than the instant
  restart here, which would add delay without changing the duplicate count.
- The writer is a single sequential loop with no retries, and the relay
  publishes one event at a time, as built in step 2. Neither is tuned. In
  `naive-hang` that means one blocked call also holds up every order after it,
  which a server handling requests concurrently would not.
- In `outbox` mode a full batch only makes progress if none of its publishes
  fails (see [How failures are counted](#how-failures-are-counted)). At high
  fail rates and large batches a run can take a long time or run into
  `-timeout`. That is a property of the current relay (a crash throws away the
  whole batch), not of the experiment.
- The hang modes slow the broker but never refuse or drop a publish, so they
  measure waiting, not error handling. A hung batch holds one pool connection.
  With the default pgx pool size, a handful of relays all hung at once would
  also starve the writer, and that is not explored.
- Delay includes the relay's poll interval (`-poll-interval`, default
  `outbox.DefaultPollInterval`). That is deliberate: it is part of what the
  outbox costs.

## Reproduce

From `patterns/outbox/`:

```sh
make up                    # start Postgres and Redpanda
make schema                # make sure the tables exist (each run copies them into its own schema)

make experiment            # one run: MODE=outbox ORDERS=10000 FAIL_RATE=0.01 BATCH=100 SEED=1
make experiment MODE=save-then-send FAIL_RATE=0.05
make experiment MODE=send-then-save FAIL_RATE=0.001 SEED=7
make experiment MODE=outbox BATCH=500
make experiment MODE=naive-hang ORDERS=1000 HANG=10s
make experiment MODE=outbox-hang ORDERS=1000 HANG=10s RELAYS=2

make experiment-all        # every configuration below, once per seed in SEEDS (default 1 2 3)
make experiment-timeouts   # increment 4: see below

make down                  # stop them and delete their data
```

For each seed, `make experiment-all` runs:

- `save-then-send`, `send-then-save` and `outbox` at FAIL_RATE 0.001, 0.01 and
  0.05, with outbox at BATCH=100;
- `outbox` at BATCH 10, 100 and 500, at FAIL_RATE=0.01;
- on 1000 orders at FAIL_RATE=0.01: `naive-hang` at HANG 1s and 10s;
  `outbox-hang` (BATCH=100, RELAYS=1) at HANG 1s and 10s; and `outbox-hang` at
  HANG=10s with RELAYS=2;
- on the same settings, `naive-hang` and `outbox-hang` at HANG=10s with
  PLACE_TIMEOUT=5s. These runs model a caller with a 5s request deadline.

That is 19 runs per seed, 57 in all. `make experiment-all SEEDS=1` does a
single pass.

**How long it takes** (an estimate from the parameters, not a measurement):

- The hang runs are bounded by the hangs themselves. At FAIL_RATE=0.01 on 1000
  orders, about ten hangs are expected per run. A one-writer `naive-hang` run, or
  a one-relay `outbox-hang` run, therefore waits roughly ten times HANG.
- Two relays wait somewhat less.
- With PLACE_TIMEOUT=5s, a `naive-hang` call waits at most 5s, so that run
  waits roughly ten times 5s. The outbox's `PlaceOrder` never waits on the
  broker, so its deadline run takes as long as the other 10s run.
- That puts the seven hang runs for one seed at about eight minutes, and
  about twenty-five minutes across three seeds.
- The other runs repeat three times as well. Of those, `outbox` at BATCH=500 is
  likely to take longest, for the reason given under the limits above.

Each run prints its counts and appends one row to the file named by `RESULTS`
(default `results/scratch.csv`, untracked), writing the header first if the
file is new. Two results files are tracked in git, so the rows behind the
tables below can be reviewed:

- `results/results.csv`: the 57 increment 3 runs. It is frozen. Its header
  predates the timeout columns, and the experiment refuses to append rows that
  would not line up with it.
- `results/increment-4.csv`: written by `make experiment-timeouts`.

The Makefile passes `RELAYS` (default 1) and `HANG` (default 5s) to every run;
the modes that do not use them ignore them. It passes `-place-timeout` only
when `PLACE_TIMEOUT` is set (for example `PLACE_TIMEOUT=5s`); it is empty by
default, which sets no deadline. `PASS_TIMEOUT` and `RELAY_IDLE_TIMEOUT`
work the same way for `-pass-timeout` and `-relay-idle-timeout`: unset, the
experiment sets neither bound, as in increment 3, even though the relay and the
store default to 5s and 60s when used on their own. The binary takes a few flags the
Makefile does not set: `-poll-interval`, `-consume-timeout`,
`-timeout` and `-keep`. Run `go -C go run ./cmd/experiment -h` for the full
list.

## CSV columns

| Column | Meaning |
|---|---|
| `timestamp` | When the run finished, UTC, RFC 3339 |
| `run_id` | Random id naming the run's schema and topic |
| `mode` | `save-then-send`, `send-then-save`, `naive-hang`, `outbox` or `outbox-hang` |
| `orders` | Orders the run tried to place |
| `fail_rate` | Probability of failure per publish at the mode's injection point: per order in the naive modes, per relay publish in the outbox modes |
| `batch` | Relay batch size; blank for the naive modes, which have no relay |
| `poll_interval_ms` | Relay poll interval; blank for the naive modes |
| `seed` | Seed for the injector's RNG |
| `injected` | Failures the injector actually caused |
| `acked` | Publishes the broker acknowledged, duplicates included |
| `restarts` | Relays started after a crash; 0 for the other modes |
| `committed` | Orders in the run's `orders` table at the end |
| `deliveries` | Records the consumer received, duplicates included |
| `lost` | Committed orders with no delivery |
| `ghost` | Distinct events whose order was never committed |
| `duplicate` | Extra deliveries of an already-received event |
| `p50_ms`, `p99_ms` | Commit-to-first-delivery delay, milliseconds; blank if nothing was delivered; negative if the event arrived before the commit |
| `consume_timed_out` | `true` if the consumer had not received every acknowledged record within `-consume-timeout`; the counts then cover only what it had |
| `relays` | Relays running side by side; blank for the naive modes |
| `hang_ms` | Length of each injected broker hang; blank except for the hang modes |
| `hangs` | Broker hangs injected; blank except for the hang modes. In `naive-hang`, each one is a blocked `PlaceOrder` call |
| `max_claim_ms` | Longest a relay pass held its claim transaction, claim to commit or rollback; blank for the naive modes |
| `max_delay_ms` | Largest commit-to-first-delivery delay; blank if nothing was delivered |
| `max_place_order_ms` | Longest single `PlaceOrder` call, all modes |
| `place_timeout_ms` | The `-place-timeout` deadline on each `PlaceOrder` call; blank when none was set |
| `pass_timeout_ms` | The relay's deadline on each pass (`-pass-timeout`); blank when none was set, and for the naive modes |
| `relay_idle_timeout_ms` | `idle_in_transaction_session_timeout` on the relay's claim (`-relay-idle-timeout`); blank when none was set, and for the naive modes |

The columns from `relays` onwards were added after the first version of the
file, and new columns only ever go on the end. Rows are never appended to a
file whose header differs from the current one, so every file is one
consistent table.

## Results

Results from 6c93eab. Rows are copied from `results/results.csv`, one row per seed.

| mode | fail_rate | batch | seed | orders | lost | ghost | duplicate | p50_ms | p99_ms |
|---|---|---|---|---|---|---|---|---|---|
| save-then-send | 0.001 |  | 1 | 10000 | 4 | 0 | 0 | 0.283 | 0.380 |
| save-then-send | 0.001 |  | 2 | 10000 | 16 | 0 | 0 | 0.277 | 0.359 |
| save-then-send | 0.001 |  | 3 | 10000 | 10 | 0 | 0 | 0.262 | 0.705 |
| save-then-send | 0.01 |  | 1 | 10000 | 95 | 0 | 0 | 0.276 | 0.396 |
| save-then-send | 0.01 |  | 2 | 10000 | 87 | 0 | 0 | 0.277 | 0.400 |
| save-then-send | 0.01 |  | 3 | 10000 | 81 | 0 | 0 | 0.266 | 0.721 |
| save-then-send | 0.05 |  | 1 | 10000 | 506 | 0 | 0 | 0.272 | 0.370 |
| save-then-send | 0.05 |  | 2 | 10000 | 519 | 0 | 0 | 0.281 | 0.374 |
| save-then-send | 0.05 |  | 3 | 10000 | 449 | 0 | 0 | 0.263 | 0.564 |
| send-then-save | 0.001 |  | 1 | 10000 | 0 | 4 | 0 | -0.339 | -0.264 |
| send-then-save | 0.001 |  | 2 | 10000 | 0 | 16 | 0 | -0.349 | -0.281 |
| send-then-save | 0.001 |  | 3 | 10000 | 0 | 10 | 0 | -0.345 | -0.265 |
| send-then-save | 0.01 |  | 1 | 10000 | 0 | 95 | 0 | -0.342 | -0.267 |
| send-then-save | 0.01 |  | 2 | 10000 | 0 | 87 | 0 | -0.342 | -0.270 |
| send-then-save | 0.01 |  | 3 | 10000 | 0 | 81 | 0 | -0.334 | -0.260 |
| send-then-save | 0.05 |  | 1 | 10000 | 0 | 506 | 0 | -0.347 | -0.267 |
| send-then-save | 0.05 |  | 2 | 10000 | 0 | 519 | 0 | -0.343 | -0.268 |
| send-then-save | 0.05 |  | 3 | 10000 | 0 | 449 | 0 | -0.288 | -0.226 |
| outbox | 0.001 | 100 | 1 | 10000 | 0 | 0 | 184 | 291.816 | 516.393 |
| outbox | 0.001 | 100 | 2 | 10000 | 0 | 0 | 664 | 293.010 | 515.082 |
| outbox | 0.001 | 100 | 3 | 10000 | 0 | 0 | 350 | 300.034 | 516.097 |
| outbox | 0.01 | 100 | 1 | 10000 | 0 | 0 | 8471 | 307.957 | 517.317 |
| outbox | 0.01 | 100 | 2 | 10000 | 0 | 0 | 6117 | 284.250 | 515.864 |
| outbox | 0.01 | 100 | 3 | 10000 | 0 | 0 | 5894 | 320.292 | 528.055 |
| outbox | 0.05 | 100 | 1 | 10000 | 0 | 0 | 338824 | 40946.671 | 85605.514 |
| outbox | 0.05 | 100 | 2 | 10000 | 0 | 0 | 351006 | 54492.340 | 87671.844 |
| outbox | 0.05 | 100 | 3 | 10000 | 0 | 0 | 299947 | 38952.372 | 73186.153 |
| outbox | 0.01 | 10 | 1 | 10000 | 0 | 0 | 530 | 290.141 | 500.963 |
| outbox | 0.01 | 10 | 2 | 10000 | 0 | 0 | 504 | 288.101 | 497.918 |
| outbox | 0.01 | 10 | 3 | 10000 | 0 | 0 | 473 | 286.469 | 500.644 |
| outbox | 0.01 | 500 | 1 | 10000 | 0 | 0 | 291698 | 40205.256 | 70119.886 |
| outbox | 0.01 | 500 | 2 | 10000 | 0 | 0 | 283882 | 25298.849 | 64912.235 |
| outbox | 0.01 | 500 | 3 | 10000 | 0 | 0 | 234889 | 18067.863 | 50957.411 |

The batch-100, fail-rate-0.01 outbox configuration runs twice per seed (once in
each sweep). The table keeps one row per seed for it: the run from the
fail-rate sweep. The batch-sweep runs are in `results/results.csv`.

Slow broker, dual write (`naive-hang`, 1000 orders, fail_rate 0.01). The rows
with a 5000 ms place timeout model a caller with a 5s request deadline:

| hang_ms | place_timeout_ms | seed | hangs | max_place_order_ms | lost | p50_ms | p99_ms | max_delay_ms |
|---|---|---|---|---|---|---|---|---|
| 1000 | none | 1 | 11 | 1008.130 | 0 | 0.309 | 1001.956 | 1003.815 |
| 1000 | none | 2 | 14 | 1007.107 | 0 | 0.307 | 1002.313 | 1006.117 |
| 1000 | none | 3 | 7 | 1004.584 | 0 | 0.299 | 1.279 | 1004.139 |
| 10000 | none | 1 | 11 | 10006.837 | 0 | 0.305 | 10001.934 | 10005.126 |
| 10000 | none | 2 | 14 | 10007.415 | 0 | 0.364 | 10003.138 | 10006.418 |
| 10000 | none | 3 | 7 | 10004.215 | 0 | 0.297 | 1.193 | 10003.736 |
| 10000 | 5000 | 1 | 11 | 5001.221 | 11 | 0.312 | 1.482 | 16.569 |
| 10000 | 5000 | 2 | 14 | 5001.451 | 14 | 0.375 | 1.475 | 17.272 |
| 10000 | 5000 | 3 | 7 | 5002.136 | 7 | 0.294 | 1.375 | 15.454 |

Slow broker, outbox relay (`outbox-hang`, 1000 orders, fail_rate 0.01, batch 100):

| hang_ms | relays | place_timeout_ms | seed | hangs | max_claim_ms | max_place_order_ms | p50_ms | p99_ms | max_delay_ms | lost | duplicate |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 1 | none | 1 | 11 | 2061.853 | 11.974 | 4270.975 | 11128.584 | 11130.046 | 0 | 0 |
| 1000 | 1 | none | 2 | 14 | 3087.459 | 13.908 | 9187.039 | 14083.990 | 14086.654 | 0 | 0 |
| 1000 | 1 | none | 3 | 7 | 2058.498 | 11.812 | 3342.719 | 6951.003 | 6953.342 | 0 | 0 |
| 10000 | 1 | none | 1 | 11 | 20062.849 | 7.415 | 40199.819 | 110034.840 | 110036.410 | 0 | 0 |
| 10000 | 1 | none | 2 | 14 | 30088.199 | 16.330 | 90212.453 | 140112.712 | 140115.086 | 0 | 0 |
| 10000 | 1 | none | 3 | 7 | 20071.492 | 13.924 | 30369.854 | 69887.152 | 69890.742 | 0 | 0 |
| 10000 | 2 | none | 1 | 11 | 40061.457 | 17.353 | 20455.666 | 59771.972 | 59773.884 | 0 | 0 |
| 10000 | 2 | none | 2 | 14 | 40071.889 | 16.493 | 40108.810 | 69976.769 | 69980.138 | 0 | 0 |
| 10000 | 2 | none | 3 | 7 | 20056.591 | 15.979 | 10303.260 | 39605.059 | 39608.441 | 0 | 0 |
| 10000 | 1 | 5000 | 1 | 11 | 20063.539 | 13.357 | 40216.055 | 110037.193 | 110043.619 | 0 | 0 |
| 10000 | 1 | 5000 | 2 | 14 | 30080.871 | 14.742 | 90256.731 | 140207.043 | 140208.978 | 0 | 0 |
| 10000 | 1 | 5000 | 3 | 7 | 20078.104 | 15.743 | 30374.986 | 69981.741 | 69982.668 | 0 | 0 |

### What the results show

Ranges below are across seeds 1 to 3. They come from one laptop and simulated
failures (see [Limits](#limits-to-keep-in-mind-when-reading-results)), so read
them for direction and shape, not size.

**1. Swapping the two writes changes the failure, it doesn't remove it.** Every
injected failure in `save-then-send` became a lost event, and every one in
`send-then-save` became a ghost event, one for one: for the same seed and rate
the counts match exactly (for example 95, 87 and 81 at a 1% rate). Neither
ordering of a dual write is safe; they only choose which side is wrong.

**2. The outbox lost nothing.** No `outbox` run, at any fail rate or batch
size, had a lost or a ghost event. The cost moved to duplicates and delay.

**3. At low failure rates the cost is mostly the poll interval.** With batch
100 at a 0.1% or 1% rate, the median delay was about 285 to 320 ms and p99
about 500 to 530 ms, against the 500 ms poll interval. Duplicates were about
180 to 660 per 10,000 orders at 0.1%, and about 5,900 to 8,500 at 1%.

**4. Batch size and failure rate together decide whether the relay keeps up.**
A crash anywhere in a batch rolls back the whole batch, so a batch only
commits if all its publishes succeed: a probability of (1 − rate)^batch. That
is about 90% for batch 10 at 1%, 37% for batch 100 at 1%, and under 1% for
both batch 500 at 1% and batch 100 at 5%. The results follow that line:

- Batch 10 at 1%: about 470 to 530 duplicates, median delay about 290 ms.
- Batch 500 at 1%: about 235,000 to 292,000 duplicates, median delay 18 to 40 s.
- Batch 100 at 5%: about 300,000 to 351,000 duplicates (30 to 35 extra
  deliveries per order), median delay 39 to 54 s.

Batch size is a duplicate-and-delay setting, not only a throughput one. A
relay that crashes often needs small batches, or bookkeeping that survives a
crash part-way through a batch.

**5. A slow broker blocks the dual write's caller, and a deadline turns that
into data loss.** In `naive-hang`, the longest `PlaceOrder` call matched the
hang (about 1 s and 10 s). With a 5 s caller deadline, every hang that hit the
deadline became a lost event (11, 14 and 7, equal to the number of hangs).

**6. The outbox keeps the caller fast, but the relay holds its claim for the
whole slowdown.** In `outbox-hang`, the longest `PlaceOrder` stayed between 7
and 17 ms at every hang length, and nothing was lost or duplicated. The relay
paid instead:

- With one relay, the longest claim was 2 to 3 times the hang (about 2 to 3 s
  for 1 s hangs, 20 to 30 s for 10 s hangs), because several hangs can land in
  one batch and add up.
- That spread to every row behind it: with 10 s hangs, the longest delivery
  delay was about 70 to 140 s.
- A second relay cut the longest delay to about 40 to 70 s, because `SKIP
  LOCKED` lets it drain other rows. It didn't shorten the longest claim, which
  was 20 to 40 s.
- A 5 s caller deadline changed nothing for the outbox, because its caller
  never waits on the broker.

**The unexpected finding:** nothing bounded the hang. The relay sets no
deadline of its own, and Postgres's `idle_in_transaction_session_timeout` and
`transaction_timeout` are off by default, so the claim transaction stayed open
for as long as the broker was slow. [ADR 0003](../../docs/adr/0003-bound-how-long-a-slow-broker-holds-the-relay-claim.md)
proposes how to bound it.

## Increment 4: bounding the claim

[ADR 0003](../../docs/adr/0003-bound-how-long-a-slow-broker-holds-the-relay-claim.md)
bounds how long a slow broker can hold the relay's claim, from two sides:

- **A deadline on each relay pass** (`outbox.WithPassTimeout`, default 5s).
  When it fires mid-batch, `ProcessPending` records what the broker
  acknowledged and a failed attempt on the event in flight, and commits. That
  event is offered again on the next pass.
- **A database backstop** (`postgres.WithRelayIdleTimeout`, default 60s). The
  claim transaction sets `idle_in_transaction_session_timeout` for itself only,
  so Postgres ends the session if a publish is stuck where the deadline can't
  reach it, inside the broker client. The claim then rolls back, and any of its
  events the broker already acknowledged are sent again.

What the tests already show (`make test`, and `make test-integration` for the
Postgres ones):

- `TestPassTimeoutBoundsAStalledPublish`: a stalled publish ends at the
  deadline; the events before it are recorded, it gets a failed attempt, and
  the next pass delivers it, once.
- `TestPassTimeoutCapsTheClaim`: in the experiment harness, an hour-long
  simulated hang holds the claim for about the 50 ms test deadline, and every
  event still arrives exactly once.
- `TestRelayIdleTimeoutReleasesAStuckClaim` (Postgres): a publish that ignores
  its context holds the claim only until the idle timeout; a second relay then
  claims and sends the row, and the stuck one's publish makes it a duplicate.
- `TestRelayIdleTimeoutIsLocalToTheClaim` (Postgres): the setting does not leak
  to the connections the writers use.

### Results

12 runs (seeds 1 to 3) from commit `02a8c4e`, in `results/increment-4.csv`,
with `PASS_TIMEOUT=5s` and `RELAY_IDLE_TIMEOUT=60s`. "Before" is the matching
increment 3 rows in `results/results.csv`. Medians, with the seed range in
brackets.

**Broker hang, 1,000 orders, 1% of publishes, batch 100:**

| Hang | Relays | Longest claim, before | Longest claim, after | Max delay, before | Max delay, after | Lost / ghost / duplicate, after |
|---|---|---|---|---|---|---|
| 10s | 1 | 20.1 s [20.1–30.1] | 5.01 s [5.01–5.01] | 110 s [70–140] | 60 s [38–77] | 0 / 0 / 0 |
| 10s | 2 | 40.1 s [20.1–40.1] | 5.01 s [5.01–5.01] | 60 s [40–70] | 32 s [21–38] | 0 / 0 / 0 |
| 1s (control) | 1 | 2.06 s [2.06–3.09] | 2.08 s [2.07–3.09] | 11.1 s [7.0–14.1] | 11.0 s [6.9–14.0] | 0 / 0 / 0 |

**Crash control, 10,000 orders, 1%, batch 100:** 0 lost, 0 ghost, 6,077
duplicates [5,724–8,732], p99 delay 530 ms [525–555], longest claim 43 to 70 ms.
That is within the increment 3 range for the same setting (6,150 [5,894–8,699],
p99 517 ms [514–589]): the deadline never fires on a healthy pass.

**What this shows:**

1. **The deadline caps the claim.** With 10s hangs the longest claim fell from
   20 to 40 s to 5.01 s in every run, one and two relays alike. Hangs shorter
   than the deadline are untouched: the 1s control matches increment 3.
2. **Nothing was lost or duplicated,** and the caller still never waited on
   the broker (longest `PlaceOrder` 16 to 27 ms).
3. **The deadline does not remove the backlog delay; it shortens each stall.**
   The largest delivery delay tracks the number of hangs almost exactly:

   | | Max delay ÷ hangs, per seed |
   |---|---|
   | Increment 3, one relay | 10.0 s, 10.0 s, 10.0 s (the hang) |
   | Increment 4, one relay | 5.5 s, 5.5 s, 5.5 s (the 5s deadline plus the 0.5s poll interval) |
   | Increment 4, two relays | 2.9 s, 2.7 s, 3.0 s |

   The relay stops at the first event it can't send, to keep order, so every
   hang stalls every row behind it for one deadline plus one poll interval.
   With a slow broker the worst delay is therefore about hangs × (pass
   deadline + poll interval). A shorter deadline or a second relay shrinks
   each stall; only skipping the stuck event (and giving up strict order)
   would stop the stalls adding up.

Limits as above, plus one: these hangs happen before the broker client sees
the event, so a deadline that cuts one short never causes a duplicate here. A
real publish cut short after the broker received it would. The Postgres
backstop (60s) never fired in these runs, as every claim ended at the 5s
deadline; its behaviour rests on `TestRelayIdleTimeoutReleasesAStuckClaim`.

One limit carries over: the simulated hang happens before the broker client
sees the event, so a pass deadline that cuts it short never produces a
duplicate here. A real publish cut short after the broker received the record
would. The Postgres test above covers that case for the backstop, not for the
deadline.
