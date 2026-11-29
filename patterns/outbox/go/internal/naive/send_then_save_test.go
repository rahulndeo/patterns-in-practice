package naive_test

import (
	"context"
	"errors"
	"testing"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/naive"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

func TestSendThenSaveWritesBothSides(t *testing.T) {
	ctx := context.Background()
	store, pub := memory.NewStore(), memory.NewPublisher()
	svc := naive.NewSendThenSaveService(store, pub, naive.WithClock(fixedClock(placedAt)), naive.WithIDs(sequentialIDs()))

	got, err := svc.PlaceOrder(ctx, newRequest())
	if err != nil {
		t.Fatalf("PlaceOrder() returned error: %v", err)
	}
	if got.ID != "id-1" || !got.PlacedAt.Equal(placedAt) {
		t.Errorf("PlaceOrder() = %+v, want id-1 placed at %v", got, placedAt)
	}
	if n := len(store.Orders()); n != 1 {
		t.Errorf("store holds %d orders, want 1", n)
	}
	events := pub.Events()
	if len(events) != 1 || events[0].EventID != "id-2" || events[0].OrderID != "id-1" {
		t.Errorf("published %+v, want one event id-2 for order id-1", events)
	}
}

func TestSendThenSaveFailedCommitLeavesAGhostEvent(t *testing.T) {
	ctx := context.Background()
	pub := memory.NewPublisher()
	svc := naive.NewSendThenSaveService(brokenStore{err: errDatabase}, pub, naive.WithIDs(sequentialIDs()))

	got, err := svc.PlaceOrder(ctx, newRequest())
	if !errors.Is(err, naive.ErrGhostEvent) || !errors.Is(err, errDatabase) {
		t.Fatalf("PlaceOrder() error = %v, want ErrGhostEvent wrapping the database error", err)
	}
	if got.ID != "id-1" {
		t.Errorf("PlaceOrder() returned order %q, want id-1 so the caller can see which order the ghost names", got.ID)
	}
	if events := pub.Events(); len(events) != 1 || events[0].OrderID != "id-1" {
		t.Errorf("published %+v, want the event for id-1 already out", events)
	}
}

func TestSendThenSaveFailedPublishIsSafe(t *testing.T) {
	ctx := context.Background()
	store := memory.NewStore()
	svc := naive.NewSendThenSaveService(store, brokenPublisher{err: errBroker})

	got, err := svc.PlaceOrder(ctx, newRequest())
	if !errors.Is(err, errBroker) || errors.Is(err, naive.ErrGhostEvent) {
		t.Fatalf("PlaceOrder() error = %v, want the broker error and no ghost", err)
	}
	if got != (order.Order{}) {
		t.Errorf("PlaceOrder() returned %+v, want the zero order: nothing was written", got)
	}
	if n := len(store.Orders()); n != 0 {
		t.Errorf("store holds %d orders, want 0", n)
	}
}

func TestSendThenSaveRejectsAnInvalidRequest(t *testing.T) {
	store, pub := memory.NewStore(), memory.NewPublisher()
	svc := naive.NewSendThenSaveService(store, pub)
	if _, err := svc.PlaceOrder(context.Background(), naive.Request{CustomerID: "cust-ada", SKU: "SKU-TENT-2P"}); err == nil {
		t.Fatal("PlaceOrder() with quantity 0 succeeded, want a validation error")
	}
	if len(pub.Events()) != 0 || len(store.Orders()) != 0 {
		t.Error("an invalid request reached the broker or the store")
	}
}
