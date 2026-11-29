// Package outbox places an order with a transactional outbox: the order row and
// the OrderPlaced event are committed in one database transaction, and a
// separate Relay moves committed events to the broker afterwards.
//
// It is the fix for the defect package naive documents. There is no window in
// which the order exists and the event does not: the event sits in the outbox
// table, durable, until the relay has seen the broker acknowledge it.
//
// The price is stated up front, because the tests assert it:
//
//   - Delivery is at least once. A relay that publishes an event and dies before
//     recording that it did will publish it again. Consumers must deduplicate,
//     and OrderPlaced.EventID is there so they can.
//   - Delivery is late by up to one relay poll interval.
//   - The relay is a second process to run and watch. A stopped relay loses
//     nothing, but nothing reaches the broker either; the backlog is the signal.
package outbox

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

// Store is the one write PlaceOrder makes.
type Store interface {
	// InsertOrderWithEvent commits o and e in a single transaction. When it
	// returns nil both are durable; when it returns an error neither is.
	InsertOrderWithEvent(ctx context.Context, o order.Order, e order.OrderPlaced) error
}

// Request is one order a customer is trying to place.
type Request struct {
	CustomerID string
	SKU        string
	Quantity   int
}

// Service places orders by writing the order and its event together. It has no
// broker dependency at all, so the request path never waits on the broker and
// the hang described in broker.DefaultDeliveryTimeout cannot reach a caller.
// The relay still waits on the broker, and can still hang: see Relay.
type Service struct {
	store Store
	now   func() time.Time
	newID func() string
}

// Option overrides a Service default.
type Option func(*Service)

// WithClock replaces the clock used for the order's PlacedAt.
func WithClock(now func() time.Time) Option {
	return func(s *Service) { s.now = now }
}

// WithIDs replaces the source of order and event identifiers. Tests use it to
// make both predictable.
func WithIDs(newID func() string) Option {
	return func(s *Service) { s.newID = newID }
}

// NewService returns a Service writing to store.
func NewService(store Store, opts ...Option) *Service {
	s := &Service{store: store, now: time.Now, newID: uuid.NewString}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// PlaceOrder validates the request and commits the order together with its
// OrderPlaced event. Compare naive.Service.PlaceOrder: there is one write, so
// there is one outcome, and no error means "the order exists but nobody will
// hear about it".
func (s *Service) PlaceOrder(ctx context.Context, req Request) (order.Order, error) {
	o, err := order.New(s.newID(), req.CustomerID, req.SKU, req.Quantity, s.now())
	if err != nil {
		return order.Order{}, fmt.Errorf("build order: %w", err)
	}
	e := order.PlacedEvent(s.newID(), o)
	if err := s.store.InsertOrderWithEvent(ctx, o, e); err != nil {
		return order.Order{}, fmt.Errorf("insert order %s with event %s: %w", o.ID, e.EventID, err)
	}
	return o, nil
}
