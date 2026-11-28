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

- **Increment 1 (here)** — `go/internal/naive` places an order with the dual
  write and nothing else. `naive.ErrEventLost` names the failure.
- **Increment 2** — adds the outbox table and the relay that drains it.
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
| 2 | The outbox | The message is no longer lost | Planned |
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
make test     # runs the tests, including the forced failures
make demo     # places orders and checks that both sides match
```

To use a real database and broker:

```sh
make up                 # start Postgres and Redpanda
make test-integration   # run the tests that need them
make demo-real          # run the demo against them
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

