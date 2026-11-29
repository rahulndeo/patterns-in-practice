package experiment

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

// fakeBroker is a broker and its consumer in one: every acknowledged publish
// is delivered at once. It can trace publishes into a shared log.
type fakeBroker struct {
	mu         sync.Mutex
	deliveries []Delivery
	trace      *tracer
	refuse     error
	// hangs counts the broker hangs the run's fake Sleep was asked for.
	hangs atomic.Int64
}

func (b *fakeBroker) Publish(_ context.Context, e order.OrderPlaced) error {
	if b.refuse != nil {
		return b.refuse
	}
	b.trace.add("publish " + e.OrderID)
	b.mu.Lock()
	defer b.mu.Unlock()
	b.deliveries = append(b.deliveries, Delivery{EventID: e.EventID, OrderID: e.OrderID, At: time.Now()})
	return nil
}

func (b *fakeBroker) WaitFor(_ context.Context, n int) ([]Delivery, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.deliveries) < n {
		return slices.Clone(b.deliveries), context.DeadlineExceeded
	}
	return slices.Clone(b.deliveries), nil
}

// tracer records, in order, what the write path did. A nil tracer records
// nothing.
type tracer struct {
	mu  sync.Mutex
	log []string
}

func (t *tracer) add(s string) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.log = append(t.log, s)
}

// tracingStore logs each committed order write.
type tracingStore struct {
	*memory.Store
	trace *tracer
}

func (s tracingStore) InsertOrder(ctx context.Context, o order.Order) error {
	if err := s.Store.InsertOrder(ctx, o); err != nil {
		return err
	}
	s.trace.add("commit " + o.ID)
	return nil
}

func (s tracingStore) InsertOrderWithEvent(ctx context.Context, o order.Order, e order.OrderPlaced) error {
	if err := s.Store.InsertOrderWithEvent(ctx, o, e); err != nil {
		return err
	}
	s.trace.add("commit " + o.ID)
	return nil
}

// tracingInjector fails on the calls listed in failOn (1-based, counted at its
// point only) and logs every failure it causes.
type tracingInjector struct {
	point  Point
	failOn map[int]bool
	trace  *tracer

	mu    sync.Mutex
	calls int
}

func (in *tracingInjector) Fail(at Point) bool {
	if at != in.point {
		return false
	}
	in.mu.Lock()
	in.calls++
	fail := in.failOn[in.calls]
	in.mu.Unlock()
	if fail {
		in.trace.add("FAIL " + at.String())
	}
	return fail
}

func memoryIDs(s *memory.Store) func(context.Context) ([]string, error) {
	return func(context.Context) ([]string, error) {
		var ids []string
		for _, o := range s.Orders() {
			ids = append(ids, o.ID)
		}
		return ids, nil
	}
}

func testConfig(m Mode, orders int) Config {
	return Config{Mode: m, Orders: orders, BatchSize: 10, PollInterval: time.Millisecond, ConsumeTimeout: time.Second, Hang: time.Hour}
}

func run(t *testing.T, cfg Config, inj Injector, trace *tracer) (Result, *memory.Store, *fakeBroker) {
	t.Helper()
	ms := memory.NewStore()
	b := &fakeBroker{trace: trace}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := Run(ctx, cfg, Deps{
		Store:             tracingStore{Store: ms, trace: trace},
		Publisher:         b,
		Consumer:          b,
		Injector:          inj,
		CommittedOrderIDs: memoryIDs(ms),
		// An hour-long hang that returns at once: the test sees that it was
		// asked for without waiting for it.
		Sleep: func(context.Context, time.Duration) error { b.hangs.Add(1); return nil },
	})
	if err != nil {
		t.Fatalf("Run(%+v) returned error: %v", cfg, err)
	}
	return res, ms, b
}

func TestModePoints(t *testing.T) {
	want := map[Mode]Point{SaveThenSend: BeforePublish, SendThenSave: BeforeCommit, NaiveHang: DuringPublish, Outbox: AfterPublish, OutboxHang: DuringPublish}
	for _, m := range Modes {
		if got := m.Point(); got != want[m] {
			t.Errorf("%s.Point() = %v, want %v", m, got, want[m])
		}
		parsed, err := ParseMode(string(m))
		if err != nil || parsed != m {
			t.Errorf("ParseMode(%q) = %q, %v", m, parsed, err)
		}
	}
	if _, err := ParseMode("two-phase-commit"); err == nil {
		t.Error("ParseMode accepted an unknown mode")
	}
}

// The next three tests fail exactly one order in a run of three, and check
// from the trace that the failure landed between the mode's two writes.

func TestSaveThenSendFailsAfterTheCommitBeforeThePublish(t *testing.T) {
	trace := &tracer{}
	inj := &tracingInjector{point: SaveThenSend.Point(), failOn: map[int]bool{2: true}, trace: trace}
	res, ms, _ := run(t, testConfig(SaveThenSend, 3), inj, trace)

	ids := orderIDsInCommitOrder(trace)
	want := []string{
		"commit " + ids[0], "publish " + ids[0],
		"commit " + ids[1], "FAIL before-publish",
		"commit " + ids[2], "publish " + ids[2],
	}
	if !slices.Equal(trace.log, want) {
		t.Errorf("trace = %q\nwant  %q", trace.log, want)
	}
	if res.Lost != 1 || res.Ghost != 0 || res.Duplicate != 0 || res.Injected != 1 {
		t.Errorf("result = %+v, want exactly one lost event", res)
	}
	if n := len(ms.Orders()); n != 3 {
		t.Errorf("store holds %d orders, want all 3 committed", n)
	}
}

func TestSendThenSaveFailsAfterThePublishBeforeTheCommit(t *testing.T) {
	trace := &tracer{}
	inj := &tracingInjector{point: SendThenSave.Point(), failOn: map[int]bool{2: true}, trace: trace}
	res, ms, b := run(t, testConfig(SendThenSave, 3), inj, trace)

	if len(trace.log) != 6 {
		t.Fatalf("trace = %q, want 6 entries", trace.log)
	}
	// publish o1, commit o1, publish o2, FAIL, publish o3, commit o3.
	if trace.log[2][:8] != "publish " || trace.log[3] != "FAIL before-commit" || trace.log[4][:8] != "publish " {
		t.Errorf("trace = %q, want the failure straight after the second publish", trace.log)
	}
	if res.Ghost != 1 || res.Lost != 0 || res.Duplicate != 0 || res.Injected != 1 {
		t.Errorf("result = %+v, want exactly one ghost event", res)
	}
	if n, d := len(ms.Orders()), len(b.deliveries); n != 2 || d != 3 {
		t.Errorf("store holds %d orders and broker %d events, want 2 and 3", n, d)
	}
}

func TestOutboxRelayDiesAfterThePublishAndRedeliversTheBatch(t *testing.T) {
	trace := &tracer{}
	ms := memory.NewStore()
	var noFires atomic.Int64
	store := newHookedStore(tracingStore{Store: ms, trace: trace}, &tracingInjector{}, time.Now, &noFires)

	// Fill the outbox first so the batch is known: five events, batch of ten.
	if err := placeAll(context.Background(), testConfig(Outbox, 5), store, nil); err != nil {
		t.Fatalf("placeAll: %v", err)
	}
	trace.log = nil

	// Kill the relay on its third publish. The first pass sends e1..e3 and
	// dies; its claim rolls back; the restart sends e1..e5.
	inj := &tracingInjector{point: AfterPublish, failOn: map[int]bool{3: true}, trace: trace}
	b := &fakeBroker{trace: trace}
	var fired, acked atomic.Int64
	pub := &relayPublisher{inner: b, inj: inj, fired: &fired, acked: &acked}
	done := make(chan struct{})
	close(done)
	restarts, err := runRelay(context.Background(), store, pub, testConfig(Outbox, 5), done, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("runRelay: %v", err)
	}

	ids := orderIDsInCommitOrder(&tracer{log: orderCommitTrace(ms)})
	want := []string{
		"publish " + ids[0], "publish " + ids[1], "publish " + ids[2], "FAIL after-publish",
		"publish " + ids[0], "publish " + ids[1], "publish " + ids[2], "publish " + ids[3], "publish " + ids[4],
	}
	if !slices.Equal(trace.log, want) {
		t.Errorf("trace = %q\nwant  %q", trace.log, want)
	}
	if restarts != 1 || fired.Load() != 1 || acked.Load() != 8 {
		t.Errorf("restarts=%d fired=%d acked=%d, want 1, 1, 8", restarts, fired.Load(), acked.Load())
	}
	if pending, _ := ms.CountPending(context.Background()); pending != 0 {
		t.Errorf("%d events still pending after the restarted relay finished", pending)
	}

	var commits []Commit
	for _, id := range ids {
		commits = append(commits, Commit{OrderID: id})
	}
	rep := Reconcile(commits, b.deliveries)
	if rep.Duplicate != 3 || rep.Lost != 0 || rep.Ghost != 0 {
		t.Errorf("report = %+v, want 3 duplicates (the batch up to the crash), none lost", rep)
	}
}

func TestRunAtScaleInMemory(t *testing.T) {
	const orders = 2000
	for _, m := range Modes {
		t.Run(string(m), func(t *testing.T) {
			inj := mustInjector(t, m.Point(), 0.05, 1)
			res, _, b := run(t, testConfig(m, orders), inj, nil)

			wantHangs := 0
			if m.Hangs() {
				wantHangs = res.Injected
			}
			if res.Hangs != wantHangs || int(b.hangs.Load()) != wantHangs {
				t.Errorf("Hangs = %d and the broker was asked to hang %d times; want %d", res.Hangs, b.hangs.Load(), wantHangs)
			}

			if res.Injected == 0 || res.Injected != inj.Fired() {
				t.Fatalf("Injected = %d, injector fired %d; want equal and non-zero", res.Injected, inj.Fired())
			}
			if res.ConsumeTimedOut {
				t.Error("consumer timed out against a broker that delivers instantly")
			}
			switch m {
			case SaveThenSend:
				if res.Lost != res.Injected || res.Ghost != 0 || res.Duplicate != 0 || res.Committed != orders {
					t.Errorf("result = %+v, want every injected failure lost and nothing else", res)
				}
			case SendThenSave:
				if res.Ghost != res.Injected || res.Lost != 0 || res.Duplicate != 0 || res.Committed != orders-res.Injected {
					t.Errorf("result = %+v, want every injected failure a ghost and nothing else", res)
				}
			case Outbox:
				if res.Lost != 0 || res.Ghost != 0 || res.Committed != orders {
					t.Errorf("result = %+v, want nothing lost and no ghosts", res)
				}
				if res.Duplicate < res.Injected || res.Restarts != res.Injected {
					t.Errorf("result = %+v, want at least one duplicate and one restart per crash", res)
				}
				if res.Acked != orders+res.Duplicate {
					t.Errorf("acked %d, want orders + duplicates = %d", res.Acked, orders+res.Duplicate)
				}
			case NaiveHang, OutboxHang:
				// A hang that ends delays the batch; it neither loses nor
				// repeats anything, because nothing in the relay gives up on it.
				if res.Lost+res.Ghost+res.Duplicate+res.Restarts != 0 || res.Committed != orders || res.Acked != orders {
					t.Errorf("result = %+v, want every order delivered exactly once", res)
				}
			}
			if len(res.Delays) != res.Committed-res.Lost {
				t.Errorf("%d delay samples, want one per delivered committed order", len(res.Delays))
			}
		})
	}
}

func TestRunWithNoFailuresAgrees(t *testing.T) {
	for _, m := range Modes {
		t.Run(string(m), func(t *testing.T) {
			res, _, _ := run(t, testConfig(m, 50), mustInjector(t, m.Point(), 0, 1), nil)
			if res.Committed != 50 || res.Deliveries != 50 || res.Lost+res.Ghost+res.Duplicate+res.Injected != 0 {
				t.Errorf("result = %+v, want 50 committed, 50 delivered, nothing wrong", res)
			}
		})
	}
}

func TestRunStopsOnARealFailure(t *testing.T) {
	refused := errors.New("broker unavailable")
	for _, m := range []Mode{SaveThenSend, SendThenSave} {
		t.Run(string(m), func(t *testing.T) {
			ms := memory.NewStore()
			b := &fakeBroker{refuse: refused}
			_, err := Run(context.Background(), testConfig(m, 3), Deps{
				Store: ms, Publisher: b, Consumer: b,
				Injector:          mustInjector(t, m.Point(), 0, 1),
				CommittedOrderIDs: memoryIDs(ms),
			})
			if !errors.Is(err, refused) {
				t.Errorf("Run() error = %v, want the broker's refusal: its effect on the counts is unknown", err)
			}
		})
	}
}

func TestRunValidatesConfig(t *testing.T) {
	ok := testConfig(Outbox, 1)
	bad := map[string]func(*Config){
		"unknown mode":     func(c *Config) { c.Mode = "nope" },
		"no orders":        func(c *Config) { c.Orders = 0 },
		"no batch":         func(c *Config) { c.BatchSize = 0 },
		"no poll interval": func(c *Config) { c.PollInterval = 0 },
		"no timeout":       func(c *Config) { c.ConsumeTimeout = 0 },
	}
	for name, mutate := range bad {
		t.Run(name, func(t *testing.T) {
			cfg := ok
			mutate(&cfg)
			if _, err := Run(context.Background(), cfg, Deps{}); err == nil {
				t.Errorf("Run(%+v) succeeded, want a validation error", cfg)
			}
		})
	}
}

func orderIDsInCommitOrder(tr *tracer) []string {
	var ids []string
	for _, s := range tr.log {
		var id string
		if _, err := fmt.Sscanf(s, "commit %s", &id); err == nil {
			ids = append(ids, id)
		}
	}
	return ids
}

// orderCommitTrace rebuilds a commit trace from the outbox, in seq order.
func orderCommitTrace(s *memory.Store) []string {
	var out []string
	for _, r := range s.Outbox() {
		out = append(out, "commit "+r.Event.OrderID)
	}
	return out
}
