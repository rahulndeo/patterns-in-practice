package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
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

func newRequest() outbox.Request {
	return outbox.Request{CustomerID: "cust-ada", SKU: "SKU-TENT-2P", Quantity: 2}
}

func newService(store outbox.Store) *outbox.Service {
	return outbox.NewService(store, outbox.WithClock(fixedClock(placedAt)), outbox.WithIDs(sequentialIDs()))
}

// placeOrders places n orders and fails the test on any error.
func placeOrders(t *testing.T, svc *outbox.Service, n int) []order.Order {
	t.Helper()
	out := make([]order.Order, 0, n)
	for i := range n {
		o, err := svc.PlaceOrder(context.Background(), newRequest())
		if err != nil {
			t.Fatalf("PlaceOrder() %d returned error: %v", i, err)
		}
		out = append(out, o)
	}
	return out
}

func pending(t *testing.T, s *memory.Store) int {
	t.Helper()
	n, err := s.CountPending(context.Background())
	if err != nil {
		t.Fatalf("CountPending() returned error: %v", err)
	}
	return n
}

func eventIDs(events []order.OrderPlaced) []string {
	ids := make([]string, len(events))
	for i, e := range events {
		ids[i] = e.EventID
	}
	return ids
}

// brokenStore stands in for a database that will not take the write.
type brokenStore struct{ err error }

func (s brokenStore) InsertOrderWithEvent(context.Context, order.Order, order.OrderPlaced) error {
	return s.err
}

// switchablePublisher refuses every event while down is set, and otherwise
// passes it to a recording publisher.
type switchablePublisher struct {
	inner *memory.Publisher
	down  bool
}

func (p *switchablePublisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	if p.down {
		return errBroker
	}
	return p.inner.Publish(ctx, e)
}

// flakyPublisher fails only its nth call.
type flakyPublisher struct {
	inner  *memory.Publisher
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

// errCrash marks the point a relay process dies.
var errCrash = errors.New("relay process killed")

// crashAfterPublish models the relay dying after the broker acknowledged a
// batch and before the transaction recording that could commit. The publish
// happens; the bookkeeping does not.
type crashAfterPublish struct {
	inner *memory.Store
}

func (s crashAfterPublish) ProcessPending(ctx context.Context, limit int, publish outbox.PublishFunc) (int, error) {
	return s.inner.ProcessPending(ctx, limit, func(ctx context.Context, batch []outbox.Pending) (int, error) {
		if _, err := publish(ctx, batch); err != nil {
			return 0, err
		}
		return 0, errCrash
	})
}

func TestPlaceOrderWritesOrderAndEventTogether(t *testing.T) {
	store := memory.NewStore()
	got := placeOrders(t, newService(store), 1)[0]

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
	if orders := store.Orders(); len(orders) != 1 || orders[0] != wantOrder {
		t.Errorf("stored orders = %+v, want exactly %+v", orders, wantOrder)
	}

	rows := store.Outbox()
	if len(rows) != 1 {
		t.Fatalf("outbox holds %d rows, want 1", len(rows))
	}
	wantEvent := order.OrderPlaced{
		EventID:    "id-2",
		OrderID:    "id-1",
		CustomerID: "cust-ada",
		SKU:        "SKU-TENT-2P",
		Quantity:   2,
		OccurredAt: placedAt,
	}
	if rows[0].Event != wantEvent {
		t.Errorf("outbox event = %+v, want %+v", rows[0].Event, wantEvent)
	}
	if rows[0].Published {
		t.Error("outbox row is already published; PlaceOrder must not talk to the broker")
	}
}

// The store is the only thing PlaceOrder writes to, so its failure is the only
// failure there is, and it leaves nothing behind.
func TestPlaceOrderStoreFailureWritesNothing(t *testing.T) {
	svc := newService(brokenStore{err: errDatabase})

	got, err := svc.PlaceOrder(context.Background(), newRequest())
	if !errors.Is(err, errDatabase) {
		t.Fatalf("PlaceOrder() error = %v, want it to wrap the database error", err)
	}
	if got != (order.Order{}) {
		t.Errorf("PlaceOrder() = %+v, want the zero Order", got)
	}
}

func TestPlaceOrderRejectsInvalidRequestBeforeWriting(t *testing.T) {
	cases := []struct {
		name string
		req  outbox.Request
		want error
	}{
		{"no customer", outbox.Request{SKU: "SKU-TENT-2P", Quantity: 1}, order.ErrMissingCustomerID},
		{"no sku", outbox.Request{CustomerID: "cust-ada", Quantity: 1}, order.ErrMissingSKU},
		{"zero quantity", outbox.Request{CustomerID: "cust-ada", SKU: "SKU-TENT-2P"}, order.ErrInvalidQuantity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := memory.NewStore()
			if _, err := newService(store).PlaceOrder(context.Background(), c.req); !errors.Is(err, c.want) {
				t.Fatalf("PlaceOrder() error = %v, want %v", err, c.want)
			}
			if n := len(store.Orders()); n != 0 {
				t.Errorf("stored %d orders for an invalid request, want 0", n)
			}
			if n := len(store.Outbox()); n != 0 {
				t.Errorf("wrote %d outbox rows for an invalid request, want 0", n)
			}
		})
	}
}

func TestRelayPublishesPendingEventsInOrder(t *testing.T) {
	ctx := context.Background()
	store, pub := memory.NewStore(), memory.NewPublisher()
	placeOrders(t, newService(store), 3)

	n, err := outbox.NewRelay(store, pub).Drain(ctx)
	if err != nil {
		t.Fatalf("Drain() returned error: %v", err)
	}
	if n != 3 {
		t.Errorf("Drain() published %d, want 3", n)
	}
	if got, want := eventIDs(pub.Events()), []string{"id-2", "id-4", "id-6"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("published event ids = %v, want %v", got, want)
	}
	if p := pending(t, store); p != 0 {
		t.Errorf("CountPending() = %d after a drain, want 0", p)
	}

	// A second drain has nothing to do and must not resend.
	if n, err := outbox.NewRelay(store, pub).Drain(ctx); err != nil || n != 0 {
		t.Errorf("second Drain() = %d, %v; want 0, nil", n, err)
	}
	if got := len(pub.Events()); got != 3 {
		t.Errorf("published %d events after two drains, want 3", got)
	}
}

// The counterpart of naive's TestPlaceOrderRunLeavesDatabaseAheadOfBroker: the
// same broker outage, and afterwards the two sides agree.
func TestBrokerOutageDelaysEventsButLosesNone(t *testing.T) {
	ctx := context.Background()
	store, recorder := memory.NewStore(), memory.NewPublisher()
	pub := &switchablePublisher{inner: recorder, down: true}
	relay := outbox.NewRelay(store, pub)

	// Orders keep succeeding while the broker is down: the request path no
	// longer depends on it.
	const orders = 5
	placeOrders(t, newService(store), orders)

	n, err := relay.RunOnce(ctx)
	if !errors.Is(err, errBroker) {
		t.Fatalf("RunOnce() with the broker down: error = %v, want errBroker", err)
	}
	if n != 0 {
		t.Errorf("RunOnce() with the broker down published %d, want 0", n)
	}
	if p := pending(t, store); p != orders {
		t.Errorf("CountPending() = %d during the outage, want %d: every event is still owed", p, orders)
	}
	first := store.Outbox()[0]
	if first.Attempts != 1 || first.LastError == "" {
		t.Errorf("first outbox row = attempts %d, last error %q; want the failed attempt recorded", first.Attempts, first.LastError)
	}

	pub.down = false
	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("Drain() after recovery returned error: %v", err)
	}
	stored, _ := store.CountOrders(ctx)
	if published := len(recorder.Events()); published != stored {
		t.Errorf("after recovery: %d orders stored, %d events published; want them equal", stored, published)
	}
}

// Stopping at the first refused event, rather than skipping it, is what keeps
// a consumer from seeing a later event before an earlier one.
func TestRelayStopsAtFirstFailureAndResumesInOrder(t *testing.T) {
	ctx := context.Background()
	store, recorder := memory.NewStore(), memory.NewPublisher()
	pub := &flakyPublisher{inner: recorder, failOn: 2}
	relay := outbox.NewRelay(store, pub)
	placeOrders(t, newService(store), 3)

	n, err := relay.RunOnce(ctx)
	if !errors.Is(err, errBroker) {
		t.Fatalf("RunOnce() error = %v, want errBroker", err)
	}
	if n != 1 {
		t.Errorf("RunOnce() published %d before the failure, want 1", n)
	}
	if p := pending(t, store); p != 2 {
		t.Errorf("CountPending() = %d, want 2: the refused event and the one behind it", p)
	}

	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("Drain() returned error: %v", err)
	}
	if got, want := eventIDs(recorder.Events()), []string{"id-2", "id-4", "id-6"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("published event ids = %v, want %v", got, want)
	}
}

// The cost of the pattern, asserted rather than only described: a relay that
// dies between the broker's ack and its own commit sends the batch again.
// Duplicates, never gaps. EventID is how consumers tell.
func TestRelayCrashAfterPublishDuplicatesRatherThanLoses(t *testing.T) {
	ctx := context.Background()
	store, pub := memory.NewStore(), memory.NewPublisher()
	placeOrders(t, newService(store), 2)

	if _, err := outbox.NewRelay(crashAfterPublish{inner: store}, pub).RunOnce(ctx); !errors.Is(err, errCrash) {
		t.Fatalf("crashing RunOnce() error = %v, want errCrash", err)
	}
	if got := len(pub.Events()); got != 2 {
		t.Fatalf("broker holds %d events after the crash, want 2: the publish happened", got)
	}
	if p := pending(t, store); p != 2 {
		t.Fatalf("CountPending() = %d after the crash, want 2: nothing was recorded", p)
	}

	// The restarted relay.
	if _, err := outbox.NewRelay(store, pub).Drain(ctx); err != nil {
		t.Fatalf("Drain() after restart returned error: %v", err)
	}
	got := eventIDs(pub.Events())
	if want := []string{"id-2", "id-4", "id-2", "id-4"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("published event ids = %v, want %v", got, want)
	}
	if p := pending(t, store); p != 0 {
		t.Errorf("CountPending() = %d after restart, want 0", p)
	}
}

func TestDrainTakesAsManyBatchesAsItNeeds(t *testing.T) {
	ctx := context.Background()
	store, pub := memory.NewStore(), memory.NewPublisher()
	placeOrders(t, newService(store), 5)

	n, err := outbox.NewRelay(store, pub, outbox.WithBatchSize(2)).Drain(ctx)
	if err != nil {
		t.Fatalf("Drain() returned error: %v", err)
	}
	if n != 5 || len(pub.Events()) != 5 {
		t.Errorf("Drain() = %d, broker holds %d; want 5 and 5", n, len(pub.Events()))
	}
}

// Run is the deployed loop: it keeps polling, survives failed passes, picks up
// orders placed after it started, and stops cleanly when told to.
func TestRunKeepsPollingUntilCancelled(t *testing.T) {
	store, recorder := memory.NewStore(), memory.NewPublisher()
	pub := &flakyPublisher{inner: recorder, failOn: 1}
	relay := outbox.NewRelay(store, pub, outbox.WithPollInterval(time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- relay.Run(ctx) }()

	placeOrders(t, newService(store), 3)

	deadline := time.Now().Add(5 * time.Second)
	for pending(t, store) > 0 {
		if time.Now().After(deadline) {
			cancel()
			t.Fatalf("Run() left %d events pending after 5s", pending(t, store))
		}
		time.Sleep(time.Millisecond)
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Run() returned %v after cancel, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run() did not return after its context was cancelled")
	}
	if got := len(recorder.Events()); got != 3 {
		t.Errorf("broker holds %d events, want 3", got)
	}
}

// stallingPublisher acknowledges every event except its stallOn-th call, which
// blocks until ctx ends, the way a publish to a broker that stopped
// acknowledging does. The stalled event never reaches the broker.
type stallingPublisher struct {
	inner   *memory.Publisher
	stallOn int
	calls   int
}

func (p *stallingPublisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	p.calls++
	if p.calls == p.stallOn {
		<-ctx.Done()
		return ctx.Err()
	}
	return p.inner.Publish(ctx, e)
}

// ADR 0003: a pass deadline bounds how long a stalled publish holds the claim.
// What the broker acknowledged before the stall is recorded, the stalled event
// gets a failed attempt, and the next pass sends it. Nothing is lost.
func TestPassTimeoutBoundsAStalledPublish(t *testing.T) {
	ctx := context.Background()
	store, broker := memory.NewStore(), memory.NewPublisher()
	placeOrders(t, newService(store), 3)
	pub := &stallingPublisher{inner: broker, stallOn: 2}
	relay := outbox.NewRelay(store, pub, outbox.WithPassTimeout(50*time.Millisecond))

	start := time.Now()
	n, err := relay.RunOnce(ctx)
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("RunOnce() took %v, want about the 50ms pass deadline", took)
	}
	if n != 1 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("RunOnce() = %d, %v; want 1, context.DeadlineExceeded", n, err)
	}
	rows := store.Outbox()
	if !rows[0].Published || rows[1].Published || rows[2].Published {
		t.Fatalf("published = %v, %v, %v; want only the first", rows[0].Published, rows[1].Published, rows[2].Published)
	}
	if rows[1].Attempts != 1 || rows[1].LastError == "" {
		t.Errorf("stalled row attempts = %d, last error %q; want 1 and the deadline error", rows[1].Attempts, rows[1].LastError)
	}

	// The broker recovers; the next pass sends the rest, in order, once each.
	if _, err := relay.Drain(ctx); err != nil {
		t.Fatalf("Drain() after the stall returned error: %v", err)
	}
	if got, want := eventIDs(broker.Events()), []string{"id-2", "id-4", "id-6"}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("published event ids = %v, want %v", got, want)
	}
}

// Without a pass deadline a stalled publish holds the pass until the caller's
// own context ends: the behaviour increment 3 measured.
func TestZeroPassTimeoutLeavesThePassUnbounded(t *testing.T) {
	store, broker := memory.NewStore(), memory.NewPublisher()
	placeOrders(t, newService(store), 1)
	relay := outbox.NewRelay(store, &stallingPublisher{inner: broker, stallOn: 1}, outbox.WithPassTimeout(0))

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := relay.RunOnce(ctx)
	if took := time.Since(start); took < 200*time.Millisecond {
		t.Errorf("RunOnce() returned after %v, want it to wait for the caller's 200ms deadline", took)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("RunOnce() error = %v, want the caller's context.DeadlineExceeded", err)
	}
}
