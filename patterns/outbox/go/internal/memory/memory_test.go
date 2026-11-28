package memory_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

func mustOrder(t *testing.T, id string, placedAt time.Time) order.Order {
	t.Helper()
	o, err := order.New(id, "cust-ada", "SKU-TENT-2P", 1, placedAt)
	if err != nil {
		t.Fatalf("order.New(%q) returned error: %v", id, err)
	}
	return o
}

func TestStoreInsertAndRead(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	base := time.Date(2026, 3, 14, 9, 30, 0, 0, time.UTC)

	// Inserted newest first, to prove Orders() sorts rather than preserving
	// insertion order.
	for i, id := range []string{"order-3", "order-1", "order-2"} {
		o := mustOrder(t, id, base.Add(time.Duration(2-i)*time.Minute))
		if err := s.InsertOrder(ctx, o); err != nil {
			t.Fatalf("InsertOrder(%q) returned error: %v", id, err)
		}
	}

	got := s.Orders()
	if len(got) != 3 {
		t.Fatalf("Orders() returned %d orders, want 3", len(got))
	}
	for i, want := range []string{"order-2", "order-1", "order-3"} {
		if got[i].ID != want {
			t.Errorf("Orders()[%d].ID = %q, want %q", i, got[i].ID, want)
		}
	}

	n, err := s.CountOrders(ctx)
	if err != nil {
		t.Fatalf("CountOrders() returned error: %v", err)
	}
	if n != 3 {
		t.Errorf("CountOrders() = %d, want 3", n)
	}
}

func TestStoreRejectsDuplicateID(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	o := mustOrder(t, "order-1", time.Now())

	if err := s.InsertOrder(ctx, o); err != nil {
		t.Fatalf("first InsertOrder() returned error: %v", err)
	}
	err := s.InsertOrder(ctx, o)
	if !errors.Is(err, memory.ErrDuplicateOrder) {
		t.Fatalf("second InsertOrder() error = %v, want ErrDuplicateOrder", err)
	}
	if n, _ := s.CountOrders(ctx); n != 1 {
		t.Errorf("CountOrders() = %d after a rejected insert, want 1", n)
	}
}

// Orders() and Events() hand out copies; mutating them must not corrupt the
// recorded state the examples assert on.
func TestReadersReturnCopies(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	if err := s.InsertOrder(ctx, mustOrder(t, "order-1", time.Now())); err != nil {
		t.Fatalf("InsertOrder() returned error: %v", err)
	}
	orders := s.Orders()
	orders[0].CustomerID = "tampered"
	if s.Orders()[0].CustomerID != "cust-ada" {
		t.Error("mutating the slice from Orders() changed the Store's state")
	}

	p := memory.NewPublisher()
	if err := p.Publish(ctx, order.OrderPlaced{EventID: "event-1"}); err != nil {
		t.Fatalf("Publish() returned error: %v", err)
	}
	events := p.Events()
	events[0].EventID = "tampered"
	if p.Events()[0].EventID != "event-1" {
		t.Error("mutating the slice from Events() changed the Publisher's state")
	}
}

func TestPublisherKeepsPublicationOrder(t *testing.T) {
	ctx := context.Background()
	p := memory.NewPublisher()
	if got := p.Events(); len(got) != 0 {
		t.Fatalf("Events() on a fresh Publisher returned %d events, want 0", len(got))
	}

	for _, id := range []string{"event-1", "event-2", "event-3"} {
		if err := p.Publish(ctx, order.OrderPlaced{EventID: id}); err != nil {
			t.Fatalf("Publish(%q) returned error: %v", id, err)
		}
	}
	for i, want := range []string{"event-1", "event-2", "event-3"} {
		if got := p.Events()[i].EventID; got != want {
			t.Errorf("Events()[%d].EventID = %q, want %q", i, got, want)
		}
	}
}

// Both types are written to from several goroutines in the failure-injection
// increment, so the locking has to hold up under -race.
func TestConcurrentWrites(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	p := memory.NewPublisher()

	const writers = 32
	var wg sync.WaitGroup
	wg.Add(writers)
	for i := range writers {
		go func() {
			defer wg.Done()
			id := "order-" + string(rune('a'+i%26)) + string(rune('0'+i/26))
			if err := s.InsertOrder(ctx, mustOrder(t, id, time.Now())); err != nil {
				t.Errorf("InsertOrder(%q) returned error: %v", id, err)
			}
			if err := p.Publish(ctx, order.OrderPlaced{EventID: id}); err != nil {
				t.Errorf("Publish(%q) returned error: %v", id, err)
			}
		}()
	}
	wg.Wait()

	if n, _ := s.CountOrders(ctx); n != writers {
		t.Errorf("CountOrders() = %d, want %d", n, writers)
	}
	if got := len(p.Events()); got != writers {
		t.Errorf("len(Events()) = %d, want %d", got, writers)
	}
}
