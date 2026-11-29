package memory_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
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

// The in-memory stand-in for a transaction: a rejected half must leave the
// other half unwritten, or the outbox tests would be testing nothing.
func TestInsertOrderWithEventIsAllOrNothing(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	o := mustOrder(t, "order-1", time.Now())
	if err := s.InsertOrderWithEvent(ctx, o, order.PlacedEvent("event-1", o)); err != nil {
		t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
	}

	// Same order, new event: the order is the duplicate.
	if err := s.InsertOrderWithEvent(ctx, o, order.PlacedEvent("event-2", o)); !errors.Is(err, memory.ErrDuplicateOrder) {
		t.Errorf("duplicate order: error = %v, want ErrDuplicateOrder", err)
	}
	// New order, same event: the event is the duplicate.
	o2 := mustOrder(t, "order-2", time.Now())
	if err := s.InsertOrderWithEvent(ctx, o2, order.PlacedEvent("event-1", o2)); !errors.Is(err, memory.ErrDuplicateEvent) {
		t.Errorf("duplicate event: error = %v, want ErrDuplicateEvent", err)
	}

	if n, _ := s.CountOrders(ctx); n != 1 {
		t.Errorf("CountOrders() = %d after two rejected writes, want 1", n)
	}
	if n := len(s.Outbox()); n != 1 {
		t.Errorf("outbox holds %d rows after two rejected writes, want 1", n)
	}
}

func TestProcessPendingMarksThePublishedPrefix(t *testing.T) {
	ctx := context.Background()
	s := memory.NewStore()
	for _, id := range []string{"order-1", "order-2", "order-3"} {
		o := mustOrder(t, id, time.Now())
		if err := s.InsertOrderWithEvent(ctx, o, order.PlacedEvent("event-"+id, o)); err != nil {
			t.Fatalf("InsertOrderWithEvent(%q) returned error: %v", id, err)
		}
	}

	errRefused := errors.New("refused")
	n, err := s.ProcessPending(ctx, 10, func(_ context.Context, batch []outbox.Pending) (int, error) {
		if len(batch) != 3 {
			t.Errorf("batch has %d events, want 3", len(batch))
		}
		for i, p := range batch {
			if p.Seq != int64(i+1) {
				t.Errorf("batch[%d].Seq = %d, want %d", i, p.Seq, i+1)
			}
		}
		return 1, errRefused
	})
	if n != 1 || !errors.Is(err, errRefused) {
		t.Fatalf("ProcessPending() = %d, %v; want 1, errRefused", n, err)
	}

	rows := s.Outbox()
	if !rows[0].Published || rows[1].Published || rows[2].Published {
		t.Errorf("published flags = %v %v %v, want true false false", rows[0].Published, rows[1].Published, rows[2].Published)
	}
	if rows[1].Attempts != 1 || rows[1].LastError != "refused" {
		t.Errorf("row 2 = attempts %d, last error %q; want 1, %q", rows[1].Attempts, rows[1].LastError, "refused")
	}
	if rows[2].Attempts != 0 {
		t.Errorf("row 3 attempts = %d, want 0: it was never offered to the broker", rows[2].Attempts)
	}
	if p, _ := s.CountPending(ctx); p != 2 {
		t.Errorf("CountPending() = %d, want 2", p)
	}

	// The limit is respected, and only unpublished rows are offered.
	_, _ = s.ProcessPending(ctx, 1, func(_ context.Context, batch []outbox.Pending) (int, error) {
		if len(batch) != 1 || batch[0].Seq != 2 {
			t.Errorf("limited batch = %+v, want only seq 2", batch)
		}
		return 0, nil
	})
}

func TestProcessPendingOnAnEmptyOutboxDoesNotCallPublish(t *testing.T) {
	n, err := memory.NewStore().ProcessPending(context.Background(), 10, func(context.Context, []outbox.Pending) (int, error) {
		t.Error("publish called with nothing pending")
		return 0, nil
	})
	if n != 0 || err != nil {
		t.Errorf("ProcessPending() = %d, %v; want 0, nil", n, err)
	}
}
