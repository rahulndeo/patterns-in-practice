package experiment

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
)

// Store is every write and read the three modes make. postgres.Store and
// memory.Store both satisfy it.
type Store interface {
	InsertOrder(ctx context.Context, o order.Order) error
	outbox.Store
	outbox.RelayStore
	CountPending(ctx context.Context) (int, error)
}

// hookedStore asks the injector about BeforeCommit on each order write, and
// records when each write that did commit returned.
type hookedStore struct {
	inner Store
	inj   Injector
	now   func() time.Time
	fired *atomic.Int64

	mu       sync.Mutex
	commits  map[string]time.Time
	maxClaim time.Duration
	maxPlace time.Duration
}

func newHookedStore(inner Store, inj Injector, now func() time.Time, fired *atomic.Int64) *hookedStore {
	return &hookedStore{inner: inner, inj: inj, now: now, fired: fired, commits: make(map[string]time.Time)}
}

func (s *hookedStore) InsertOrder(ctx context.Context, o order.Order) error {
	if s.inj.Fail(BeforeCommit) {
		s.fired.Add(1)
		return ErrInjected
	}
	if err := s.inner.InsertOrder(ctx, o); err != nil {
		return err
	}
	s.committed(o.ID)
	return nil
}

func (s *hookedStore) InsertOrderWithEvent(ctx context.Context, o order.Order, e order.OrderPlaced) error {
	if s.inj.Fail(BeforeCommit) {
		s.fired.Add(1)
		return ErrInjected
	}
	if err := s.inner.InsertOrderWithEvent(ctx, o, e); err != nil {
		return err
	}
	s.committed(o.ID)
	return nil
}

func (s *hookedStore) committed(orderID string) {
	at := s.now()
	s.mu.Lock()
	s.commits[orderID] = at
	s.mu.Unlock()
}

func (s *hookedStore) commitTime(orderID string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.commits[orderID]
}

// ProcessPending times each relay pass, from just before the claim to just
// after its commit or rollback, which is how long its claim transaction and
// row locks were held. It records the time even when a crash unwinds through
// it.
func (s *hookedStore) ProcessPending(ctx context.Context, limit int, publish outbox.PublishFunc) (int, error) {
	start := s.now()
	defer func() {
		held := s.now().Sub(start)
		s.mu.Lock()
		s.maxClaim = max(s.maxClaim, held)
		s.mu.Unlock()
	}()
	return s.inner.ProcessPending(ctx, limit, publish)
}

// placed records how long one PlaceOrder call took, end to end.
func (s *hookedStore) placed(d time.Duration) {
	s.mu.Lock()
	s.maxPlace = max(s.maxPlace, d)
	s.mu.Unlock()
}

// longestPlaceOrder returns the longest PlaceOrder call placed has seen.
func (s *hookedStore) longestPlaceOrder() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxPlace
}

// longestClaim returns the longest pass ProcessPending has timed.
func (s *hookedStore) longestClaim() time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxClaim
}

func (s *hookedStore) CountPending(ctx context.Context) (int, error) {
	return s.inner.CountPending(ctx)
}

// writerPublisher is the publisher the request path uses in the naive modes.
// A failure at BeforePublish stands in for the process dying before the
// publish: the event never reaches the broker, and nothing retries it. A
// failure at DuringPublish is a broker that hangs for hang and then takes the
// event, with PlaceOrder, and the caller, waiting on it.
type writerPublisher struct {
	inner outbox.Publisher
	inj   Injector
	fired *atomic.Int64
	acked *atomic.Int64
	hang  time.Duration
	sleep func(context.Context, time.Duration) error
}

func (p *writerPublisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	if p.inj.Fail(BeforePublish) {
		p.fired.Add(1)
		return ErrInjected
	}
	if p.inj.Fail(DuringPublish) {
		p.fired.Add(1)
		// Only ctx ends the hang early; naive.Service sets no deadline of its
		// own. If it does end early the event is never sent, and because the
		// hang was injected the run counts that as an injected outcome (a lost
		// event) rather than stopping.
		if err := p.sleep(ctx, p.hang); err != nil {
			return fmt.Errorf("publish event %s: %w: broker hang interrupted: %w", e.EventID, ErrInjected, err)
		}
	}
	if err := p.inner.Publish(ctx, e); err != nil {
		return err
	}
	p.acked.Add(1)
	return nil
}

// relayCrash is the panic value relayPublisher kills a relay with.
type relayCrash struct{}

// relayPublisher is the publisher the outbox relay uses. A failure at
// DuringPublish makes the broker hang for hang before it takes the event; the
// relay waits, as it does on a real broker, holding its claim transaction. A
// failure at AfterPublish kills the relay just after the broker acknowledged
// an event.
//
// The kill is a panic, because nothing gentler is a crash. Returning an error
// or cancelling the context both let ProcessPending record the events the
// broker already has (it is written to). A panic unwinds through it instead:
// its deferred rollback runs, as Postgres would roll back the transaction of
// a connection that vanished, and every event in the batch stays unpublished.
// runRelay recovers the panic and starts a fresh relay, as a supervisor
// restarting the process would.
type relayPublisher struct {
	inner outbox.Publisher
	inj   Injector
	fired *atomic.Int64
	acked *atomic.Int64
	hang  time.Duration
	sleep func(context.Context, time.Duration) error
}

func (p *relayPublisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	if p.inj.Fail(DuringPublish) {
		p.fired.Add(1)
		// The hang ends early only if ctx does: the relay's pass deadline
		// (Config.PassTimeout), when set, or the run ending.
		if err := p.sleep(ctx, p.hang); err != nil {
			// No event id here: the relay already names the event and its
			// seq when it wraps this error.
			return fmt.Errorf("broker hang interrupted: %w", err)
		}
	}
	if err := p.inner.Publish(ctx, e); err != nil {
		return err
	}
	p.acked.Add(1)
	if p.inj.Fail(AfterPublish) {
		p.fired.Add(1)
		panic(relayCrash{})
	}
	return nil
}

// sleepCtx waits for d, or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
