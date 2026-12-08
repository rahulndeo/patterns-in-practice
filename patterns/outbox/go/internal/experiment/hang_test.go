package experiment

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
)

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// fakeClock only moves when a hang advances it, so claim times are exact.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return nil
}

func TestSleepCtx(t *testing.T) {
	if err := sleepCtx(context.Background(), time.Millisecond); err != nil {
		t.Errorf("sleepCtx(1ms) = %v, want nil", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if err := sleepCtx(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Errorf("sleepCtx on a cancelled context = %v, want context.Canceled", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("sleepCtx on a cancelled context took %v", took)
	}
}

func TestHangEndsWhenTheContextDoes(t *testing.T) {
	b := &fakeBroker{}
	var fired, acked atomic.Int64
	pub := &relayPublisher{
		inner: b, inj: &tracingInjector{point: DuringPublish, failOn: map[int]bool{1: true}},
		fired: &fired, acked: &acked, hang: time.Hour, sleep: sleepCtx,
	}
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)

	err := pub.Publish(ctx, order.OrderPlaced{EventID: "e1", OrderID: "o1"})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Publish during a cancelled hang = %v, want context.Canceled", err)
	}
	if len(b.deliveries) != 0 || acked.Load() != 0 || fired.Load() != 1 {
		t.Errorf("deliveries=%d acked=%d fired=%d, want 0, 0, 1: an interrupted hang publishes nothing",
			len(b.deliveries), acked.Load(), fired.Load())
	}
}

func TestHangFiresOnlyInTheHangModes(t *testing.T) {
	// Both publishers ask about DuringPublish, so which mode hangs is decided
	// by the injector's point alone. At rate 1 every other mode's point fires
	// too; none of them may turn into a hang.
	for _, m := range Modes {
		t.Run(string(m), func(t *testing.T) {
			inj := mustInjector(t, m.Point(), 1, 1)
			var fired, acked atomic.Int64
			slept := 0
			sleep := func(context.Context, time.Duration) error { slept++; return nil }
			w := &writerPublisher{inner: &fakeBroker{}, inj: inj, fired: &fired, acked: &acked, hang: time.Second, sleep: sleep}
			r := &relayPublisher{inner: &fakeBroker{}, inj: inj, fired: &fired, acked: &acked, hang: time.Second, sleep: sleep}

			_ = w.Publish(context.Background(), order.OrderPlaced{EventID: "e1", OrderID: "o1"})
			func() {
				defer func() { _ = recover() }() // outbox's point kills the relay
				_ = r.Publish(context.Background(), order.OrderPlaced{EventID: "e2", OrderID: "o2"})
			}()

			want := 0
			if m.Hangs() {
				want = 2
			}
			if slept != want {
				t.Errorf("%s: publishers hung %d times, want %d", m, slept, want)
			}
		})
	}
}

// naiveHangRun runs three naive-hang orders, hanging the second one's publish.
func naiveHangRun(t *testing.T, cfg Config, d Deps) Result {
	t.Helper()
	ms := memory.NewStore()
	b := &fakeBroker{}
	d.Store, d.Publisher, d.Consumer, d.CommittedOrderIDs = ms, b, b, memoryIDs(ms)
	d.Injector = &tracingInjector{point: DuringPublish, failOn: map[int]bool{2: true}}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	res, err := Run(ctx, cfg, d)
	if err != nil {
		t.Fatalf("Run(%+v) returned error: %v", cfg, err)
	}
	return res
}

func TestNaiveHangHoldsPlaceOrderForTheWholeHang(t *testing.T) {
	clock := &fakeClock{now: t0}
	cfg := testConfig(NaiveHang, 3)
	cfg.Hang = 7 * time.Second
	res := naiveHangRun(t, cfg, Deps{Now: clock.Now, Sleep: clock.Sleep})

	// The clock moves only during the hang, so the hung call took exactly
	// the hang and no call took longer.
	if res.LongestPlaceOrder != 7*time.Second {
		t.Errorf("LongestPlaceOrder = %v, want 7s", res.LongestPlaceOrder)
	}
	if res.Hangs != 1 || res.Lost != 0 || res.Committed != 3 || res.Deliveries != 3 {
		t.Errorf("result = %+v, want one hang and every order delivered: a hang that ends loses nothing", res)
	}
}

func TestNaiveHangCutShortByADeadlineLosesTheEvent(t *testing.T) {
	cfg := testConfig(NaiveHang, 3)
	cfg.Hang = time.Hour
	cfg.PlaceTimeout = 20 * time.Millisecond
	start := time.Now()
	res := naiveHangRun(t, cfg, Deps{}) // the real, context-aware sleep

	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("run took %v; the deadline did not end the hang", took)
	}
	if res.Hangs != 1 || res.Lost != 1 || res.Committed != 3 || res.Deliveries != 2 {
		t.Errorf("result = %+v, want the hung order committed and its event lost", res)
	}
	if res.LongestPlaceOrder < cfg.PlaceTimeout {
		t.Errorf("LongestPlaceOrder = %v, want at least the %v deadline", res.LongestPlaceOrder, cfg.PlaceTimeout)
	}
}

func TestNaiveHangCutShortByTheRunEndsTheRun(t *testing.T) {
	// Without a per-call deadline only the run's own context ends a hang, and
	// a cancelled run is an error, not a result.
	ms := memory.NewStore()
	b := &fakeBroker{}
	cfg := testConfig(NaiveHang, 3)
	ctx, cancel := context.WithCancel(context.Background())
	time.AfterFunc(20*time.Millisecond, cancel)
	_, err := Run(ctx, cfg, Deps{
		Store: ms, Publisher: b, Consumer: b, CommittedOrderIDs: memoryIDs(ms),
		Injector: &tracingInjector{point: DuringPublish, failOn: map[int]bool{1: true}},
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Run() error = %v, want context.Canceled", err)
	}
}

func TestClaimIsHeldForTheWholeHang(t *testing.T) {
	clock := &fakeClock{now: t0}
	var noFires atomic.Int64
	ms := memory.NewStore()
	store := newHookedStore(ms, &tracingInjector{}, clock.Now, &noFires)
	if err := placeAll(context.Background(), testConfig(OutboxHang, 3), store, nil); err != nil {
		t.Fatalf("placeAll: %v", err)
	}

	b := &fakeBroker{}
	var fired, acked atomic.Int64
	pub := &relayPublisher{
		inner: b, inj: &tracingInjector{point: DuringPublish, failOn: map[int]bool{2: true}},
		fired: &fired, acked: &acked, hang: 7 * time.Second, sleep: clock.Sleep,
	}
	done := make(chan struct{})
	close(done)
	if _, err := runRelay(context.Background(), store, pub, testConfig(OutboxHang, 3), done, discard()); err != nil {
		t.Fatalf("runRelay: %v", err)
	}

	// The clock moves only during the hang, so the one pass that published
	// held its claim for exactly the hang, and no pass held it for longer.
	if got := store.longestClaim(); got != 7*time.Second {
		t.Errorf("longestClaim() = %v, want 7s", got)
	}
	if len(b.deliveries) != 3 || acked.Load() != 3 {
		t.Errorf("%d delivered, %d acked; want all 3 once each", len(b.deliveries), acked.Load())
	}
}

func TestClaimTimeIsRecordedWhenARelayCrashes(t *testing.T) {
	clock := &fakeClock{now: t0}
	var noFires atomic.Int64
	store := newHookedStore(memory.NewStore(), &tracingInjector{}, clock.Now, &noFires)
	if err := placeAll(context.Background(), testConfig(Outbox, 1), store, nil); err != nil {
		t.Fatalf("placeAll: %v", err)
	}
	func() {
		defer func() { _ = recover() }()
		_, _ = store.ProcessPending(context.Background(), 1, func(ctx context.Context, _ []outbox.Pending) (int, error) {
			_ = clock.Sleep(ctx, 3*time.Second)
			panic(relayCrash{})
		})
	}()
	if got := store.longestClaim(); got != 3*time.Second {
		t.Errorf("longestClaim() after a crash = %v, want 3s", got)
	}
}

// skipLockedStore is an outbox table whose claims skip rows another pass
// holds, which is what FOR UPDATE SKIP LOCKED gives the Postgres store and
// what memory.Store does not model.
type skipLockedStore struct {
	mu   sync.Mutex
	rows []*skipRow
	seq  int64
}

type skipRow struct {
	p                 outbox.Pending
	claimed, finished bool
}

func (s *skipLockedStore) InsertOrder(context.Context, order.Order) error { return nil }

func (s *skipLockedStore) InsertOrderWithEvent(_ context.Context, _ order.Order, e order.OrderPlaced) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	s.rows = append(s.rows, &skipRow{p: outbox.Pending{Seq: s.seq, Event: e}})
	return nil
}

func (s *skipLockedStore) ProcessPending(ctx context.Context, limit int, publish outbox.PublishFunc) (int, error) {
	s.mu.Lock()
	var claimed []*skipRow
	var batch []outbox.Pending
	for _, r := range s.rows {
		if len(batch) == limit {
			break
		}
		if !r.claimed && !r.finished {
			r.claimed = true
			claimed = append(claimed, r)
			batch = append(batch, r.p)
		}
	}
	s.mu.Unlock()
	defer func() { // commit or roll back: the locks go either way
		s.mu.Lock()
		for _, r := range claimed {
			r.claimed = false
		}
		s.mu.Unlock()
	}()
	if len(batch) == 0 {
		return 0, nil
	}

	n, err := publish(ctx, batch)
	s.mu.Lock()
	for _, r := range claimed[:n] {
		r.finished = true
	}
	s.mu.Unlock()
	return n, err
}

func (s *skipLockedStore) CountPending(context.Context) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, r := range s.rows {
		if !r.finished {
			n++
		}
	}
	return n, nil
}

func (b *fakeBroker) count() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return len(b.deliveries)
}

// hangScenario puts ten events in a skip-locked outbox, starts relays relays
// with a batch of five, and hangs the first publish until the test releases
// it. It returns how many events were delivered while the hang held, then the
// final deliveries.
func hangScenario(t *testing.T, relays int) (duringHang int, final []Delivery) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var noFires atomic.Int64
	store := newHookedStore(&skipLockedStore{}, &tracingInjector{}, time.Now, &noFires)
	cfg := testConfig(OutboxHang, 10)
	cfg.BatchSize = 5
	if err := placeAll(ctx, cfg, store, nil); err != nil {
		t.Fatalf("placeAll: %v", err)
	}

	hung, release := make(chan struct{}), make(chan struct{})
	b := &fakeBroker{}
	var fired, acked atomic.Int64
	pub := &relayPublisher{
		inner: b, inj: &tracingInjector{point: DuringPublish, failOn: map[int]bool{1: true}},
		fired: &fired, acked: &acked, hang: time.Hour,
		sleep: func(ctx context.Context, _ time.Duration) error {
			close(hung)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		},
	}

	done := make(chan struct{})
	close(done)
	errs := make(chan error, relays)
	for range relays {
		go func() {
			_, err := runRelay(ctx, store, pub, cfg, done, discard())
			errs <- err
		}()
	}

	<-hung
	// With a second relay, wait for it to drain the batch the hung relay is
	// not holding. With one, there is nothing to wait for; a short pause
	// gives a wrongly-unblocked relay the chance to show itself.
	want := 0
	if relays > 1 {
		want = 5
	}
	deadline := time.Now().Add(5 * time.Second)
	for b.count() < want && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(20 * time.Millisecond)
	duringHang = b.count()

	close(release)
	for range relays {
		if err := <-errs; err != nil {
			t.Fatalf("runRelay: %v", err)
		}
	}
	return duringHang, b.deliveries
}

func TestOneRelayStallsBehindAHungPublish(t *testing.T) {
	during, final := hangScenario(t, 1)
	if during != 0 {
		t.Errorf("%d events delivered while the only relay was hung, want 0", during)
	}
	if rep := Reconcile(nil, final); len(final) != 10 || rep.Duplicate != 0 {
		t.Errorf("after the hang: %d delivered, %d duplicates; want 10 and 0", len(final), rep.Duplicate)
	}
}

func TestASecondRelayDrainsPastAHungOne(t *testing.T) {
	during, final := hangScenario(t, 2)
	if during != 5 {
		t.Errorf("%d events delivered while one relay was hung, want 5: the other batch, skipped past the held rows", during)
	}
	if rep := Reconcile(nil, final); len(final) != 10 || rep.Duplicate != 0 {
		t.Errorf("after the hang: %d delivered, %d duplicates; want 10 and 0", len(final), rep.Duplicate)
	}
}

func TestRunWithTwoRelaysInMemory(t *testing.T) {
	cfg := testConfig(OutboxHang, 500)
	cfg.Relays = 2
	res, _, _ := run(t, cfg, mustInjector(t, DuringPublish, 0.05, 3), nil)
	if res.Lost+res.Ghost+res.Duplicate != 0 || res.Committed != 500 || res.Hangs == 0 {
		t.Errorf("result = %+v, want 500 delivered once each, with some hangs", res)
	}
}

// ADR 0003: with a pass deadline, a hang no longer holds the claim for its full
// length. The pass gives up at the deadline, the hung event is retried on the
// next pass, and every event still arrives exactly once (the simulated hang
// happens before the broker sees the event, so there is nothing to duplicate).
func TestPassTimeoutCapsTheClaim(t *testing.T) {
	var noFires atomic.Int64
	ms := memory.NewStore()
	store := newHookedStore(ms, &tracingInjector{}, time.Now, &noFires)
	cfg := testConfig(OutboxHang, 3)
	cfg.Hang = time.Hour
	cfg.PassTimeout = 50 * time.Millisecond
	if err := placeAll(context.Background(), cfg, store, nil); err != nil {
		t.Fatalf("placeAll: %v", err)
	}

	b := &fakeBroker{}
	var fired, acked atomic.Int64
	pub := &relayPublisher{
		inner: b, inj: &tracingInjector{point: DuringPublish, failOn: map[int]bool{2: true}},
		fired: &fired, acked: &acked, hang: cfg.Hang, sleep: sleepCtx,
	}
	done := make(chan struct{})
	close(done)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := runRelay(ctx, store, pub, cfg, done, discard()); err != nil {
		t.Fatalf("runRelay: %v", err)
	}

	if got := store.longestClaim(); got >= time.Second {
		t.Errorf("longestClaim() = %v, want about the 50ms pass deadline, not the hour-long hang", got)
	}
	if fired.Load() != 1 {
		t.Errorf("%d hangs fired, want 1", fired.Load())
	}
	if len(b.deliveries) != 3 || acked.Load() != 3 {
		t.Errorf("%d delivered, %d acked; want all 3 once each", len(b.deliveries), acked.Load())
	}
}
