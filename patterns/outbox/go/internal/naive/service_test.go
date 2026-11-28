package naive_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/naive"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

var (
	placedAt    = time.Date(2026, 3, 14, 9, 30, 0, 0, time.UTC)
	errBroker   = errors.New("broker unreachable")
	errDatabase = errors.New("connection refused")
)

// sequentialIDs hands out id-1, id-2, ... so a test can name the ids it expects.
func sequentialIDs() func() string {
	n := 0
	return func() string {
		n++
		return fmt.Sprintf("id-%d", n)
	}
}

func fixedClock(t time.Time) func() time.Time {
	return func() time.Time { return t }
}

func newRequest() naive.Request {
	return naive.Request{CustomerID: "cust-ada", SKU: "SKU-TENT-2P", Quantity: 2}
}

// brokenStore stands in for a database that will not take the write.
type brokenStore struct{ err error }

func (s brokenStore) InsertOrder(context.Context, order.Order) error { return s.err }

// brokenPublisher stands in for a broker that will not take the event.
type brokenPublisher struct{ err error }

func (p brokenPublisher) Publish(context.Context, order.OrderPlaced) error { return p.err }

// flakyPublisher delegates to a real publisher but fails the nth call, which is
// how the divergence test produces a partial run.
type flakyPublisher struct {
	inner  naive.EventPublisher
	failOn int
	calls  int
}

func (p *flakyPublisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	p.calls++
	if p.calls == p.failOn {
		return errBroker
	}
	return p.inner.Publish(ctx, e)
}

// cancellingPublisher models the process losing the broker mid-publish: the
// context is already done by the time the event would go out.
type cancellingPublisher struct{ cancel context.CancelFunc }

func (p cancellingPublisher) Publish(ctx context.Context, _ order.OrderPlaced) error {
	p.cancel()
	return ctx.Err()
}

func TestPlaceOrderWritesBothSides(t *testing.T) {
	ctx := context.Background()
	store, pub := memory.NewStore(), memory.NewPublisher()
	svc := naive.NewService(store, pub, naive.WithClock(fixedClock(placedAt)), naive.WithIDs(sequentialIDs()))

	got, err := svc.PlaceOrder(ctx, newRequest())
	if err != nil {
		t.Fatalf("PlaceOrder() returned error: %v", err)
	}

	wantOrder := order.Order{
		ID:         "id-1",
		CustomerID: "cust-ada",
		SKU:        "SKU-TENT-2P",
		Quantity:   2,
		Status:     order.StatusPlaced,
		PlacedAt:   placedAt,
	}
	if got != wantOrder {
		t.Errorf("PlaceOrder() = %+v, want %+v", got, wantOrder)
	}

	orders := store.Orders()
	if len(orders) != 1 || orders[0] != wantOrder {
		t.Errorf("stored orders = %+v, want exactly %+v", orders, wantOrder)
	}

	events := pub.Events()
	if len(events) != 1 {
		t.Fatalf("published %d events, want 1", len(events))
	}
	wantEvent := order.OrderPlaced{
		EventID:    "id-2",
		OrderID:    "id-1",
		CustomerID: "cust-ada",
		SKU:        "SKU-TENT-2P",
		Quantity:   2,
		OccurredAt: placedAt,
	}
	if events[0] != wantEvent {
		t.Errorf("published event = %+v, want %+v", events[0], wantEvent)
	}
}

// The defect this package documents: the broker refuses the event after the
// order is already durable. The order exists, the event does not, and no retry
// here can fix it.
func TestPlaceOrderLosesTheEventWhenPublishFails(t *testing.T) {
	ctx := context.Background()
	store := memory.NewStore()
	svc := naive.NewService(store, brokenPublisher{err: errBroker},
		naive.WithClock(fixedClock(placedAt)), naive.WithIDs(sequentialIDs()))

	got, err := svc.PlaceOrder(ctx, newRequest())
	if !errors.Is(err, naive.ErrEventLost) {
		t.Fatalf("PlaceOrder() error = %v, want ErrEventLost", err)
	}
	if !errors.Is(err, errBroker) {
		t.Errorf("PlaceOrder() error = %v, want it to wrap the broker's own error", err)
	}
	if got.ID == "" {
		t.Error("PlaceOrder() returned the zero order, want the committed order it could not announce")
	}

	// The committed-but-unannounced state, asserted from both sides.
	if orders := store.Orders(); len(orders) != 1 {
		t.Errorf("stored orders = %d, want 1: the row was committed before the publish failed", len(orders))
	} else if orders[0].ID != got.ID {
		t.Errorf("stored order id = %q, want the returned order %q", orders[0].ID, got.ID)
	}
}

// A context that dies in the publish window is the common shape of the same
// bug: a timeout or a dropped connection, not a refusal.
func TestPlaceOrderLosesTheEventWhenContextDies(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := memory.NewStore()
	svc := naive.NewService(store, cancellingPublisher{cancel: cancel},
		naive.WithClock(fixedClock(placedAt)), naive.WithIDs(sequentialIDs()))

	_, err := svc.PlaceOrder(ctx, newRequest())
	if !errors.Is(err, naive.ErrEventLost) {
		t.Fatalf("PlaceOrder() error = %v, want ErrEventLost", err)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("PlaceOrder() error = %v, want it to wrap context.Canceled", err)
	}
	if n, _ := store.CountOrders(ctx); n != 1 {
		t.Errorf("CountOrders() = %d, want 1: the order outlives the cancelled publish", n)
	}
}

// A store failure is the harmless case: both systems stay empty, so it must not
// be reported as ErrEventLost.
func TestPlaceOrderStoreFailureWritesNothing(t *testing.T) {
	ctx := context.Background()
	pub := memory.NewPublisher()
	svc := naive.NewService(brokenStore{err: errDatabase}, pub,
		naive.WithClock(fixedClock(placedAt)), naive.WithIDs(sequentialIDs()))

	got, err := svc.PlaceOrder(ctx, newRequest())
	if !errors.Is(err, errDatabase) {
		t.Fatalf("PlaceOrder() error = %v, want it to wrap the database error", err)
	}
	if errors.Is(err, naive.ErrEventLost) {
		t.Error("PlaceOrder() reported ErrEventLost for a failed insert; nothing was committed, so nothing was lost")
	}
	if got != (order.Order{}) {
		t.Errorf("PlaceOrder() = %+v, want the zero Order", got)
	}
	if n := len(pub.Events()); n != 0 {
		t.Errorf("published %d events after a failed insert, want 0", n)
	}
}

func TestPlaceOrderRejectsInvalidRequestBeforeWriting(t *testing.T) {
	cases := []struct {
		name string
		req  naive.Request
		want error
	}{
		{"no customer", naive.Request{SKU: "SKU-TENT-2P", Quantity: 1}, order.ErrMissingCustomerID},
		{"no sku", naive.Request{CustomerID: "cust-ada", Quantity: 1}, order.ErrMissingSKU},
		{"zero quantity", naive.Request{CustomerID: "cust-ada", SKU: "SKU-TENT-2P"}, order.ErrInvalidQuantity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			store, pub := memory.NewStore(), memory.NewPublisher()
			svc := naive.NewService(store, pub, naive.WithClock(fixedClock(placedAt)), naive.WithIDs(sequentialIDs()))

			if _, err := svc.PlaceOrder(ctx, c.req); !errors.Is(err, c.want) {
				t.Fatalf("PlaceOrder() error = %v, want %v", err, c.want)
			}
			if n, _ := store.CountOrders(ctx); n != 0 {
				t.Errorf("stored %d orders for an invalid request, want 0", n)
			}
			if n := len(pub.Events()); n != 0 {
				t.Errorf("published %d events for an invalid request, want 0", n)
			}
		})
	}
}

// The number increment 3 will put a graph around: across a run of orders, one
// broker blip leaves the database permanently ahead of the broker.
func TestPlaceOrderRunLeavesDatabaseAheadOfBroker(t *testing.T) {
	ctx := context.Background()
	store := memory.NewStore()
	recorder := memory.NewPublisher()
	pub := &flakyPublisher{inner: recorder, failOn: 3}
	svc := naive.NewService(store, pub, naive.WithClock(fixedClock(placedAt)), naive.WithIDs(sequentialIDs()))

	const orders = 5
	lost := 0
	for i := range orders {
		if _, err := svc.PlaceOrder(ctx, newRequest()); err != nil {
			if !errors.Is(err, naive.ErrEventLost) {
				t.Fatalf("PlaceOrder() %d returned an unexpected error: %v", i, err)
			}
			lost++
		}
	}

	if lost != 1 {
		t.Errorf("lost %d events, want 1", lost)
	}
	stored, err := store.CountOrders(ctx)
	if err != nil {
		t.Fatalf("CountOrders() returned error: %v", err)
	}
	published := len(recorder.Events())
	if stored != orders {
		t.Errorf("stored %d orders, want %d", stored, orders)
	}
	if published != orders-lost {
		t.Errorf("published %d events, want %d", published, orders-lost)
	}
	if stored-published != lost {
		t.Errorf("divergence = %d orders with no event, want %d", stored-published, lost)
	}
}
