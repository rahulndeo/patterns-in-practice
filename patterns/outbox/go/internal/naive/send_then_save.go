package naive

import (
	"context"
	"errors"
	"fmt"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

// ErrGhostEvent is the mirror image of ErrEventLost: the broker has the event,
// downstream services are acting on it, and the order it describes was never
// committed.
var ErrGhostEvent = errors.New("event published but order not committed")

// SendThenSaveService places an order with the other dual-write ordering:
// publish OrderPlaced, then commit the row. Swapping the two writes does not
// remove the window between them; it changes what falls into it. A failure
// there leaves an event about an order that does not exist, instead of an order
// nobody hears about. The failure-injection experiment measures it next to
// Service; nothing should place orders this way.
type SendThenSaveService struct {
	s Service
}

// NewSendThenSaveService returns a service writing to pub and then store. It
// takes the same options as NewService.
func NewSendThenSaveService(store OrderStore, pub EventPublisher, opts ...Option) *SendThenSaveService {
	return &SendThenSaveService{s: *NewService(store, pub, opts...)}
}

// PlaceOrder publishes the event and then commits the order. When the commit
// fails it returns the order with ErrGhostEvent: the event is out, and cannot
// be called back.
func (t *SendThenSaveService) PlaceOrder(ctx context.Context, req Request) (order.Order, error) {
	s := &t.s
	o, err := order.New(s.newID(), req.CustomerID, req.SKU, req.Quantity, s.now())
	if err != nil {
		return order.Order{}, fmt.Errorf("build order: %w", err)
	}
	// A failure here is the safe kind, as in Service's first write.
	if err := s.pub.Publish(ctx, order.PlacedEvent(s.newID(), o)); err != nil {
		return order.Order{}, fmt.Errorf("publish order %s: %w", o.ID, err)
	}
	// From here on a consumer may already be shipping an order that the next
	// line fails to save.
	if err := s.store.InsertOrder(ctx, o); err != nil {
		return o, fmt.Errorf("%w: order %s: %w", ErrGhostEvent, o.ID, err)
	}
	return o, nil
}
