# 0003. Bound how long a slow broker can hold the relay's claim

- Status: proposed
- Date: 2026-12-07
- Implemented in increment 4 and measured: the longest claim under 10s hangs fell from 20 to 40 s to 5.01 s, with nothing lost or duplicated ([EXPERIMENTS.md](../../patterns/outbox/EXPERIMENTS.md#increment-4-bounding-the-claim))

## Context

[ADR 0002](0002-outbox-relay-polls-with-skip-locked.md) has the relay hold its
claim transaction (`FOR UPDATE SKIP LOCKED`) open while it publishes. Increment
3 measured what that costs when the broker is slow to acknowledge
(`outbox-hang`, see [EXPERIMENTS.md](../../patterns/outbox/EXPERIMENTS.md)):

- **Nothing bounds a slow publish today.** The relay sets no per-publish or
  per-pass deadline, and Postgres's `idle_in_transaction_session_timeout`,
  `transaction_timeout`, `statement_timeout` and `lock_timeout` are all off by
  default. `docker-compose.yml` does not set them.
- **A hang holds the claim for its full length, and the delay spreads.** With
  one relay and 10s hangs, the longest claim was about 20 to 30s and the
  longest delivery delay about 70 to 140s across seeds 1 to 3. Every row in
  the hung batch waits, and so does every row behind it.
- **A second relay only partly helps.** With two relays, `SKIP LOCKED` lets one
  keep draining while the other is hung. The longest delivery delay fell to
  about 40 to 70s, not to normal levels.
- **Nothing was lost or duplicated.** The cost is delay, a held pool
  connection and held row locks, which also hold back vacuum.
- **The dual write pays the same hang on the request path instead.** In
  `naive-hang`, `PlaceOrder` blocked the caller for the whole hang. A 5s
  caller deadline turned every hang into a lost event.

The simulated hang sits outside the Kafka client, so the client's own
`broker.DefaultDeliveryTimeout` never applied. A record stuck in flight inside
the client is a separate case that increment 3 did not test.

The question for this ADR: should the relay bound how long one publish, or one
claim, can last, and if so, where?

## Decision

Bound the claim from both sides, and keep the open-transaction model from ADR 0002:

1. **A per-pass deadline in the relay.** `Relay.RunOnce` will give each pass a
   context with a deadline (a new `WithPassTimeout` option, default 5s) and pass
   it to `ProcessPending`. A healthy batch of 100 publishes takes milliseconds,
   so 5s only ever fires on a slow broker. When it fires, the existing
   cancellation path applies: `ProcessPending` records the events the broker
   already acknowledged, records a failed attempt on the one that was hanging,
   and commits. That path is already unit-tested.
2. **A database backstop for when the Go side can't stop.** The relay's
   connections will set `idle_in_transaction_session_timeout` to 60s. It covers
   the case the deadline can't: a record stuck in flight inside the Kafka
   client, which ignores its context. Postgres then ends the session and
   releases the row locks.

The duplicate this can cause is accepted: if the deadline fires after the
broker received the hanging event, that one event goes out again on the next
pass. Consumers must already de-duplicate on `event_id`.

A lease column stays an alternative, not the plan. Revisit it if claims need
to outlive the database session, for example when publishing moves to a
separate worker.

## Alternatives considered

- **Leave it unbounded and document it.** Simplest, and honest for an example.
  A production copy would inherit an indefinite hang.
- **Per-publish deadline in the relay (`context.WithTimeout` around
  `Publish`).** Bounds the claim from the Go side, with no database settings.
  Only works if the publisher honours its context. A deadline that fires after
  the broker received the record turns into a duplicate on the next pass.
- **Postgres `idle_in_transaction_session_timeout` on the relay's
  connection.** The claim transaction is idle in transaction while the relay
  waits on the broker, so the database ends it and releases the locks even if
  the Go side is stuck. The relay then sees a dead connection mid-batch, so
  bookkeeping for already acknowledged events is lost and those events are
  sent again.
- **Postgres `transaction_timeout` (Postgres 17 and later).** Caps the whole
  claim, publishing included. It has the same duplicate trade-off, and it also
  caps a large but healthy batch.
- **Lease column (`claimed_by`, `claimed_until`) instead of an open
  transaction.** Removes the long transaction entirely, as in ADR 0002's
  alternatives. A lease that expires mid-publish causes its own duplicates,
  and it needs clock-based race tests.

## Consequences

Easier:

- The longest a slow broker can hold a claim becomes about 5s, instead of
  however long the broker stays slow. Increment 3 measured 20 to 30s claims
  with 10s hangs and one relay.
- After a hang, the relay retries within one pass deadline plus a poll
  interval, instead of waiting out the whole hang.

Harder:

- A new failure to test: a deadline that fires after the broker has the
  event. It needs a test showing exactly one extra delivery, and no loss.
- Two settings to keep consistent: the pass deadline must stay well below the
  Postgres backstop, or the backstop fires first and the acknowledged events
  in that batch are sent again.
- A broker that is slow for every publish now produces repeated failed passes
  rather than one long one. `attempts` and `last_error` show it, and the backlog
  grows either way.

To confirm it: repeat the `outbox-hang` runs at a 10s hang, with one and two
relays, and compare `max_claim_ms`, `max_delay_ms` and `duplicate` against
the increment 3 rows.
