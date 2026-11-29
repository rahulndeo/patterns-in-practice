// Package memory holds in-memory stand-ins for the order store, the outbox
// table and the event publisher, so the examples and their tests run straight
// after a clone, with no Postgres and no broker.
//
// Both types record what they were asked to write. Comparing those two records
// is how the examples show whether the database and the broker agree.
package memory

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
)

// ErrDuplicateOrder stands in for the primary key violation the real orders
// table would raise.
var ErrDuplicateOrder = errors.New("order already exists")

// ErrDuplicateEvent stands in for the unique violation on outbox.event_id.
var ErrDuplicateEvent = errors.New("event already in the outbox")

// Store keeps orders in a map and outbox rows in a slice. It is safe for
// concurrent use.
type Store struct {
	mu     sync.Mutex
	orders map[string]order.Order
	outbox []OutboxRow
	events map[string]bool // event ids in outbox, for the uniqueness check
	seq    int64

	// relayMu lets one ProcessPending run at a time, so no row is ever in two
	// batches. Postgres gets the same guarantee from FOR UPDATE SKIP LOCKED
	// while letting passes overlap; this store does not model that overlap, so
	// concurrent relays are tested only against Postgres. Writers do not take
	// relayMu, so orders keep landing while a batch is out at the broker.
	relayMu sync.Mutex
}

// OutboxRow is one row of the in-memory outbox table.
type OutboxRow struct {
	outbox.Pending
	Published bool
	LastError string
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{orders: make(map[string]order.Order), events: make(map[string]bool)}
}

// InsertOrder stores o, rejecting an id that is already present.
func (s *Store) InsertOrder(_ context.Context, o order.Order) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.orders[o.ID]; ok {
		return fmt.Errorf("%w: %s", ErrDuplicateOrder, o.ID)
	}
	s.orders[o.ID] = o
	return nil
}

// Orders returns a copy of the stored orders, oldest first, so a caller cannot
// reach back into the Store's state.
func (s *Store) Orders() []order.Order {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]order.Order, 0, len(s.orders))
	for _, o := range s.orders {
		out = append(out, o)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].PlacedAt.Equal(out[j].PlacedAt) {
			return out[i].ID < out[j].ID
		}
		return out[i].PlacedAt.Before(out[j].PlacedAt)
	})
	return out
}

// CountOrders returns how many orders are stored.
func (s *Store) CountOrders(_ context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.orders), nil
}

// InsertOrderWithEvent stores o and appends e to the outbox, or does neither.
// Both checks run before either write, which is this type's stand-in for a
// transaction.
func (s *Store) InsertOrderWithEvent(_ context.Context, o order.Order, e order.OrderPlaced) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.orders[o.ID]; ok {
		return fmt.Errorf("%w: %s", ErrDuplicateOrder, o.ID)
	}
	if s.events[e.EventID] {
		return fmt.Errorf("%w: %s", ErrDuplicateEvent, e.EventID)
	}
	s.orders[o.ID] = o
	s.events[e.EventID] = true
	s.seq++
	s.outbox = append(s.outbox, OutboxRow{Pending: outbox.Pending{Seq: s.seq, Event: e}})
	return nil
}

// ProcessPending implements outbox.RelayStore. The batch is copied out under
// the lock and handed to publish without it, as a real relay would hold row
// locks but not block the writers.
func (s *Store) ProcessPending(ctx context.Context, limit int, publish outbox.PublishFunc) (int, error) {
	s.relayMu.Lock()
	defer s.relayMu.Unlock()

	s.mu.Lock()
	var batch []outbox.Pending
	var idx []int
	for i, r := range s.outbox {
		if len(batch) == limit {
			break
		}
		if !r.Published {
			batch = append(batch, r.Pending)
			idx = append(idx, i)
		}
	}
	s.mu.Unlock()
	if len(batch) == 0 {
		return 0, nil
	}

	n, err := publish(ctx, batch)
	n = max(0, min(n, len(batch)))

	s.mu.Lock()
	defer s.mu.Unlock()
	for _, i := range idx[:n] {
		s.outbox[i].Published = true
	}
	if err != nil && n < len(batch) {
		r := &s.outbox[idx[n]]
		r.Attempts++
		r.LastError = err.Error()
	}
	return n, err
}

// CountPending returns how many outbox rows the broker has not acknowledged.
func (s *Store) CountPending(_ context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.outbox {
		if !r.Published {
			n++
		}
	}
	return n, nil
}

// Outbox returns a copy of the outbox rows in seq order.
func (s *Store) Outbox() []OutboxRow {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]OutboxRow(nil), s.outbox...)
}

// Publisher collects published events in the order it received them. It is safe
// for concurrent use.
type Publisher struct {
	mu     sync.Mutex
	events []order.OrderPlaced
}

// NewPublisher returns an empty Publisher.
func NewPublisher() *Publisher {
	return &Publisher{}
}

// Publish records e.
func (p *Publisher) Publish(_ context.Context, e order.OrderPlaced) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.events = append(p.events, e)
	return nil
}

// Events returns a copy of the published events, in publication order.
func (p *Publisher) Events() []order.OrderPlaced {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]order.OrderPlaced(nil), p.events...)
}
