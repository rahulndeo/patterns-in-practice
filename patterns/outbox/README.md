# Transactional outbox

## Section 1 — What and why
  
  ### The problem

  A service saves an order, then sends an OrderPlaced message so that other services can react to it. This happens in two different steps. If the service crashes during this process, the order will be saved but there will be no OrderPlaced message, and nobody will register that this step failed.

  ### The solution

  Save the message in the same place and in the same transactional steps as the order is saved. Either the order and the message will be saved or neither of them. Some other process will get the messages from this storage and send them. In case of failure this process will start from where it left off previously.

  ### Trade-offs:

  Messages are delivered a bit later than they might be.
  There is a chance that the message will be delivered twice. Thus it will be needed to make sure that any consumer of the message is able to safely deal with it.
  Another process needs to be running and observed.
  Option	What could go wrong	Should this option be used?
  Save, then send	Lost message	No, this is the problem we try to solve
  Send, then save	Messaged delivered for an order that didn't get saved	No
  Transaction spanning both systems	Slow and complicated implementation	Rarely
  Outbox, using some polling	Messages delivered later, never lost	Start with it
  Outbox, reading changes from the database's log	Messages delivered faster, Debezium is needed	When the polling interval is too long
  Don't deliver	a	message	at	all	Lost message	Only if losing it isn't an issue

  This solution is well known (microservices.io, Debezium).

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
- **Increment 3** — fails things on purpose against both and measures the
  difference.

Decisions land in [`docs/adr/`](../../docs/adr/) at the repo root as they're
made.


## Section 2 — How this repo proves it

### Plan

Each step is built separately, so you can see the problem before the fix.

| Step | Adds | Shows | Status |
|---|---|---|---|
| 1 | Save, then send | A message can be lost | Done |
| 2 | The outbox | The message is no longer lost | Done |
| 3 | Forced failures against both | How often each loses messages, and what the fix costs | Planned |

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

### What step 1 proves

- A message can be lost after the order is saved.
- When that happens, nothing records that a message is missing.

### What step 1 doesn't prove yet

- **A crash.** The tests return an error, and the service could still retry after an error. After a crash, there is nothing left running to retry. <!-- remove if the tests cover a crash -->
- **Send first, then save.** This order isn't tested.
- **A send that may have worked.** A real broker can time out even though it received the message.
- **How often messages are lost, and whether the fix works.** Steps 2 and 3 cover this.

### What step 2 proves

- The order and its message are saved together or not at all, checked against a real Postgres.
- A broker that refuses messages delays them; it doesn't lose them, and it doesn't fail the order.
- A relay that dies after sending sends the message again. Consumers must use `event_id` to ignore duplicates.

### What step 2 doesn't prove yet

- **A real crash.** The tests stand in for one by ending a relay pass early. Step 3 kills processes.
- **Speed.** How much the poll interval and the open transaction cost isn't measured yet. Step 3 measures it.
- **A broker that hangs.** A send that never returns holds the relay's transaction and row locks open. See `broker.DefaultDeliveryTimeout`.
- **Consumers ignoring duplicates.** There is no consumer in this repo yet.

