# 0003. Bound how long a slow broker can hold the relay's claim

- Status: proposed
- Date: 2026-12-07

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

<!-- Written by the maintainer. Prompts:
- Bound it at all for this repo, or document the risk and leave it?
- If bounding: per-publish context deadline in the relay, a Postgres session
  timeout on the relay's connection, or both? What value, and why that value
  relative to broker.DefaultDeliveryTimeout?
- What happens to the in-flight event when the bound fires: a failed attempt
  and a retry on the next pass (a possible duplicate), or something else?
- Does this push the repo toward the lease column that ADR 0002 lists as an
  alternative?
-->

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

<!-- Written by the maintainer. Prompts:
- What changes in the numbers above if the bound is added? Which increment-3
  run would you repeat to show it?
- What new failure does the bound introduce (duplicates after a timeout), and
  how is it tested?
- What should an operator alert on: max claim age, CountPending, attempts?
-->
