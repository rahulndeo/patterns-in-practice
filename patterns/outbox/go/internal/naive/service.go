// Package naive places an order with a dual write: commit the row, then publish
// the event. Two systems, two writes, no atomicity between them.
//
// This is the baseline the transactional outbox is measured against, and it is
// wrong on purpose. SendThenSaveService is the same mistake in the other order,
// with its own named defect, ErrGhostEvent. The defect has a name — ErrEventLost — so the tests and the
// failure-injection experiment in increment 3 can count it.
package naive

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

// ErrEventLost reports the divergence this package exists to demonstrate: the
// order is committed and a client reading it back will see it, but the
// OrderPlaced event never reached the broker, so no downstream service will
// ever hear about the order. Nothing in this process can reconcile the two —
// the event is owed and there is no record anywhere that it is owed.
var ErrEventLost = errors.New("order committed but event not published")

// OrderStore is the database half of the dual write.
type OrderStore interface {
	// InsertOrder commits o. Once it returns nil the order is durable.
	InsertOrder(ctx context.Context, o order.Order) error
}

// EventPublisher is the broker half of the dual write.
type EventPublisher interface {
	// Publish hands e to the broker and returns only once the broker has
	// acknowledged it.
	Publish(ctx context.Context, e order.OrderPlaced) error
}

// Request is one order a customer is trying to place.
type Request struct {
	CustomerID string
	SKU        string
	Quantity   int
}

// Service places orders against a store and a publisher it does not coordinate.
type Service struct {
	store OrderStore
	pub   EventPublisher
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

// NewService returns a Service writing to store and pub.
func NewService(store OrderStore, pub EventPublisher, opts ...Option) *Service {
	s := &Service{
		store: store,
		pub:   pub,
		now:   time.Now,
		newID: uuid.NewString,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// PlaceOrder validates the request, commits the order, then publishes
// OrderPlaced.
//
// It returns the committed order together with ErrEventLost when the row is
// durable but the event is not: the order really does exist, so the caller is
// told about it even on the error path. Callers should treat that pairing as
// the alarm it is, not as a partial success to shrug at.
func (s *Service) PlaceOrder(ctx context.Context, req Request) (order.Order, error) {
	o, err := order.New(s.newID(), req.CustomerID, req.SKU, req.Quantity, s.now())
	if err != nil {
		return order.Order{}, fmt.Errorf("build order: %w", err)
	}

	// Write one. A failure here is the safe kind: nothing was committed and
	// nothing was announced, so the caller can retry or give up freely.
	if err := s.store.InsertOrder(ctx, o); err != nil {
		return order.Order{}, fmt.Errorf("insert order %s: %w", o.ID, err)
	}

	// Everything from here to the end of Write two is the window the outbox
	// pattern closes. A broker timeout surfaces as the error below. A process
	// crash, a pod eviction or a lost network in this window never reaches the
	// line below at all, and leaves behind a committed order that nobody
	// downstream will ever see.
	//
	// Retrying the publish in a loop would narrow this window; it would not
	// close it, because the retry state lives only in this process's memory.
	//
	// Nor is an error the worst outcome here. A broker client configured for
	// correctness retries an in-flight record rather than failing it, so under
	// a real outage this call may not return at all — see
	// broker.DefaultDeliveryTimeout. A caller that has already committed its
	// order row then waits on a write that can neither succeed nor be
	// abandoned.
	if err := s.pub.Publish(ctx, order.PlacedEvent(s.newID(), o)); err != nil {
		return o, fmt.Errorf("%w: order %s: %w", ErrEventLost, o.ID, err)
	}

	return o, nil
}
