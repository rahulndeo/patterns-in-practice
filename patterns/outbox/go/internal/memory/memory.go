// Package memory holds in-memory stand-ins for the order store and the event
// publisher, so the examples and their tests run straight after a clone, with
// no Postgres and no broker.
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
)

// ErrDuplicateOrder stands in for the primary key violation the real orders
// table would raise.
var ErrDuplicateOrder = errors.New("order already exists")

// Store keeps orders in a map. It is safe for concurrent use.
type Store struct {
	mu     sync.Mutex
	orders map[string]order.Order
}

// NewStore returns an empty Store.
func NewStore() *Store {
	return &Store{orders: make(map[string]order.Order)}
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
