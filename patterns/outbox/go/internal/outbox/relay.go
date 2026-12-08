package outbox

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

// Relay defaults.
const (
	DefaultBatchSize    = 100
	DefaultPollInterval = 500 * time.Millisecond
	// DefaultPassTimeout bounds one pass: claim, publish and record. A healthy
	// batch of DefaultBatchSize takes milliseconds, so it only fires on a
	// broker that is slow to acknowledge. See docs/adr/0003.
	DefaultPassTimeout = 5 * time.Second
)

// Pending is one committed event the broker has not yet acknowledged.
type Pending struct {
	// Seq is the outbox row's position. The relay publishes in Seq order.
	Seq   int64
	Event order.OrderPlaced
	// Attempts counts earlier publishes of this event that failed.
	Attempts int
}

// PublishFunc publishes a batch in order. It returns how many events from the
// front of the batch the broker acknowledged and, if it stopped early, why.
type PublishFunc func(ctx context.Context, batch []Pending) (published int, err error)

// RelayStore is the outbox table, as the relay sees it.
type RelayStore interface {
	// ProcessPending claims up to limit unpublished events, oldest first, and
	// passes them to publish. It then marks the first n of them published and,
	// when publish returned an error, records a failed attempt against the event
	// after them. All of that commits together.
	//
	// It returns n, and publish's error if there was one. If it returns before
	// committing, none of the batch is marked, and every event in it, including
	// ones the broker already has, will be offered again.
	ProcessPending(ctx context.Context, limit int, publish PublishFunc) (int, error)
}

// Publisher is the broker. broker.Publisher and memory.Publisher satisfy it.
type Publisher interface {
	// Publish hands e to the broker and returns only once the broker has
	// acknowledged it.
	Publish(ctx context.Context, e order.OrderPlaced) error
}

// Relay moves events from the outbox table to the broker.
type Relay struct {
	store       RelayStore
	pub         Publisher
	batchSize   int
	interval    time.Duration
	passTimeout time.Duration
	log         *slog.Logger
}

// RelayOption overrides a Relay default.
type RelayOption func(*Relay)

// WithBatchSize sets how many events one pass claims. Values below 1 are
// ignored.
func WithBatchSize(n int) RelayOption {
	return func(r *Relay) {
		if n > 0 {
			r.batchSize = n
		}
	}
}

// WithPollInterval sets how long Run waits after a pass that found the outbox
// drained or failed. This is the delivery delay the outbox adds. Values below
// 1ns are ignored.
func WithPollInterval(d time.Duration) RelayOption {
	return func(r *Relay) {
		if d > 0 {
			r.interval = d
		}
	}
}

// WithPassTimeout sets the deadline on each pass. When it fires mid-batch, the
// store records the events the broker already acknowledged and a failed
// attempt on the one in flight, and that event is offered again on the next
// pass. If the broker had in fact received it, it is delivered twice, which
// consumers already handle by event_id.
//
// Zero or a negative value removes the deadline, so a pass lasts as long as
// the broker takes. That is how the relay behaved before ADR 0003, and how
// the increment 3 experiments ran.
func WithPassTimeout(d time.Duration) RelayOption {
	return func(r *Relay) {
		r.passTimeout = max(d, 0)
	}
}

// WithLogger sets where Run reports failed passes.
func WithLogger(l *slog.Logger) RelayOption {
	return func(r *Relay) {
		if l != nil {
			r.log = l
		}
	}
}

// NewRelay returns a Relay draining store into pub.
func NewRelay(store RelayStore, pub Publisher, opts ...RelayOption) *Relay {
	r := &Relay{
		store:       store,
		pub:         pub,
		batchSize:   DefaultBatchSize,
		interval:    DefaultPollInterval,
		passTimeout: DefaultPassTimeout,
		log:         slog.Default(),
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// RunOnce makes one pass: it claims a batch and publishes it in order, stopping
// at the first event the broker refuses. Stopping rather than skipping keeps the
// events for one order in the order they were written; the refused event and
// everything after it wait for the next pass.
//
// The pass runs under the relay's pass deadline (WithPassTimeout), so a broker
// that stops acknowledging cannot hold the claim, and every row behind it, for
// longer than that.
func (r *Relay) RunOnce(ctx context.Context) (int, error) {
	if r.passTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.passTimeout)
		defer cancel()
	}
	return r.store.ProcessPending(ctx, r.batchSize, r.publishInOrder)
}

// publishInOrder sends one event at a time and waits for each ack, which is
// simple to reason about and is the relay's throughput limit: a batch costs one
// broker round trip per event, all inside the store's open transaction.
//
// An event the broker refuses every time (too large, say) is retried on every
// pass and holds up everything behind it. Nothing moves it aside yet; its
// outbox row's attempts and last_error are the signal.
func (r *Relay) publishInOrder(ctx context.Context, batch []Pending) (int, error) {
	for i, p := range batch {
		if err := r.pub.Publish(ctx, p.Event); err != nil {
			return i, fmt.Errorf("publish event %s (seq %d): %w", p.Event.EventID, p.Seq, err)
		}
	}
	return len(batch), nil
}

// Drain makes passes until one finds fewer events than a full batch, or fails.
// It returns the total published. The demo and the tests use it; a deployed
// relay calls Run.
func (r *Relay) Drain(ctx context.Context) (int, error) {
	total := 0
	for {
		n, err := r.RunOnce(ctx)
		total += n
		if err != nil || n < r.batchSize {
			return total, err
		}
	}
}

// Run drains the outbox, waits one poll interval, and repeats until ctx is
// done. A failed pass is logged and retried after the interval: the events stay
// in the table, so there is nothing to give up on. Run returns nil once ctx is
// cancelled.
func (r *Relay) Run(ctx context.Context) error {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}

		n, err := r.Drain(ctx)
		switch {
		case ctx.Err() != nil:
			return nil
		case err != nil:
			r.log.WarnContext(ctx, "outbox relay pass failed; retrying after the poll interval",
				"published", n, "interval", r.interval, "err", err)
		}
		timer.Reset(r.interval)
	}
}
