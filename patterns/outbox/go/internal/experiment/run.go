package experiment

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/naive"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
)

// Config is one run's parameters.
type Config struct {
	Mode   Mode
	Orders int
	// BatchSize, PollInterval and Relays configure the relays. Only the
	// outbox modes use them. Relays is how many run side by side; zero means
	// one.
	BatchSize    int
	PollInterval time.Duration
	Relays       int
	// Hang is how long an injected broker hang lasts. Only the hang modes use
	// it.
	Hang time.Duration
	// PlaceTimeout, if positive, is a deadline on each PlaceOrder call, the
	// way a request handler might set one. Zero, the default, sets none,
	// which is what naive.Service and outbox.Service do themselves.
	PlaceTimeout time.Duration
	// PassTimeout, if positive, is the relay's deadline on each pass
	// (outbox.WithPassTimeout). Zero sets none, which is how increment 3 ran.
	PassTimeout time.Duration
	// RelayIdleTimeout records the claim transaction's
	// idle_in_transaction_session_timeout (postgres.WithRelayIdleTimeout).
	// The store applies it; Run only reports it. Zero means none.
	RelayIdleTimeout time.Duration
	// ConsumeTimeout bounds how long Run waits, after the last write, for the
	// consumer to receive every event the broker acknowledged.
	ConsumeTimeout time.Duration
}

func (c Config) validate() error {
	if c.Mode.Point() == 0 {
		return fmt.Errorf("unknown mode %q", c.Mode)
	}
	if c.Orders < 1 {
		return fmt.Errorf("orders must be at least 1, got %d", c.Orders)
	}
	if c.Mode.HasRelay() && c.BatchSize < 1 {
		return fmt.Errorf("batch size must be at least 1, got %d", c.BatchSize)
	}
	if c.Mode.HasRelay() && c.PollInterval <= 0 {
		return fmt.Errorf("poll interval must be positive, got %v", c.PollInterval)
	}
	if c.Relays < 0 {
		return fmt.Errorf("relays must not be negative, got %d", c.Relays)
	}
	if c.PlaceTimeout < 0 {
		return fmt.Errorf("place timeout must not be negative, got %v", c.PlaceTimeout)
	}
	if c.PassTimeout < 0 {
		return fmt.Errorf("pass timeout must not be negative, got %v", c.PassTimeout)
	}
	if c.RelayIdleTimeout < 0 {
		return fmt.Errorf("relay idle timeout must not be negative, got %v", c.RelayIdleTimeout)
	}
	if c.Mode.Hangs() && c.Hang <= 0 {
		return fmt.Errorf("hang must be positive, got %v", c.Hang)
	}
	if c.ConsumeTimeout <= 0 {
		return fmt.Errorf("consume timeout must be positive, got %v", c.ConsumeTimeout)
	}
	return nil
}

// Consumer reads the run's topic from the start, from before the first write.
type Consumer interface {
	// WaitFor returns every delivery received so far once there are at least
	// n of them. If ctx ends first it returns what it has, and ctx's error.
	WaitFor(ctx context.Context, n int) ([]Delivery, error)
}

// Deps are the systems a run writes to and reads from. The store and the
// publisher must be dedicated to the run: Run treats every order in the store
// and every record the consumer sees as its own.
type Deps struct {
	Store     Store
	Publisher outbox.Publisher
	Consumer  Consumer
	Injector  Injector
	// CommittedOrderIDs reads back the ids of every order the store holds. It
	// is the authority on what committed; Run's own bookkeeping only supplies
	// the commit times.
	CommittedOrderIDs func(ctx context.Context) ([]string, error)
	// Now defaults to time.Now. Commit and delivery times must come from the
	// same clock.
	Now func() time.Time
	// Sleep is how an injected broker hang waits. It defaults to a timer that
	// also returns when ctx is done; tests pass a fake.
	Sleep func(ctx context.Context, d time.Duration) error
	// Log receives relay warnings. It defaults to discarding them.
	Log *slog.Logger
}

// Result is a run's reconciliation and what the injector did to get there.
type Result struct {
	Report
	Injected int // failures the injector caused
	Acked    int // publishes the broker acknowledged, duplicates included
	Restarts int // relays started after a crash (Outbox only)
	Hangs    int // broker hangs injected (hang modes only)
	// LongestPlaceOrder is the longest any one PlaceOrder call took, which is
	// how long a caller placing an order could have been kept waiting.
	LongestPlaceOrder time.Duration
	// LongestClaim is the longest any relay pass held its claim transaction,
	// from claim to commit or rollback (outbox modes only).
	LongestClaim time.Duration
	// ConsumeTimedOut is set when the consumer had not received every
	// acknowledged event by ConsumeTimeout. The report then covers only what
	// it had.
	ConsumeTimedOut bool
}

// catalogue is obviously fake outdoor-gear stock, cycled to fill a run.
var catalogue = []naive.Request{
	{CustomerID: "cust-ada", SKU: "SKU-TENT-2P", Quantity: 1},
	{CustomerID: "cust-grace", SKU: "SKU-STOVE-MINI", Quantity: 2},
	{CustomerID: "cust-alan", SKU: "SKU-MAP-TORRIDON", Quantity: 3},
	{CustomerID: "cust-ada", SKU: "SKU-BOOT-W8", Quantity: 1},
	{CustomerID: "cust-katherine", SKU: "SKU-LAMP-USB", Quantity: 4},
}

// Run places cfg.Orders orders in cfg.Mode, one at a time and without
// retries, failing them where d.Injector says to. In the outbox modes
// cfg.Relays relays drain the outbox concurrently, each restarted whenever it
// is killed.
// Once every write is done and the outbox is empty, Run waits for the consumer
// and reconciles.
func Run(ctx context.Context, cfg Config, d Deps) (Result, error) {
	if err := cfg.validate(); err != nil {
		return Result{}, err
	}
	now := d.Now
	if now == nil {
		now = time.Now
	}
	log := d.Log
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}

	var fired, acked atomic.Int64
	store := newHookedStore(d.Store, d.Injector, now, &fired)

	sleep := d.Sleep
	if sleep == nil {
		sleep = sleepCtx
	}

	var res Result
	if cfg.Mode.HasRelay() {
		pub := &relayPublisher{inner: d.Publisher, inj: d.Injector, fired: &fired, acked: &acked, hang: cfg.Hang, sleep: sleep}
		restarts, err := placeWhileRelaying(ctx, cfg, store, pub, log)
		if err != nil {
			return Result{}, err
		}
		res.Restarts = restarts
		res.LongestClaim = store.longestClaim()
	} else {
		pub := &writerPublisher{inner: d.Publisher, inj: d.Injector, fired: &fired, acked: &acked, hang: cfg.Hang, sleep: sleep}
		if err := placeAll(ctx, cfg, store, pub); err != nil {
			return Result{}, err
		}
	}
	res.Injected = int(fired.Load())
	res.Acked = int(acked.Load())
	res.LongestPlaceOrder = store.longestPlaceOrder()
	if cfg.Mode.Hangs() {
		res.Hangs = res.Injected
	}

	cctx, cancel := context.WithTimeout(ctx, cfg.ConsumeTimeout)
	defer cancel()
	deliveries, err := d.Consumer.WaitFor(cctx, res.Acked)
	switch {
	case err == nil:
	case ctx.Err() == nil && errors.Is(err, context.DeadlineExceeded):
		res.ConsumeTimedOut = true
	default:
		return Result{}, fmt.Errorf("wait for %d deliveries: %w", res.Acked, err)
	}

	ids, err := d.CommittedOrderIDs(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("read committed orders: %w", err)
	}
	commits := make([]Commit, len(ids))
	for i, id := range ids {
		commits[i] = Commit{OrderID: id, At: store.commitTime(id)}
	}
	res.Report = Reconcile(commits, deliveries)
	return res, nil
}

// placeWhileRelaying writes the orders with cfg.Relays relays draining the
// outbox alongside, and returns once the writes are done and the outbox is
// empty. It returns the relays' total restarts. If any relay fails, the others
// are stopped.
func placeWhileRelaying(ctx context.Context, cfg Config, store *hookedStore, pub *relayPublisher, log *slog.Logger) (int, error) {
	relayCtx, stopRelays := context.WithCancel(ctx)
	defer stopRelays()
	writesDone := make(chan struct{})

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		restarts int
		firstErr error
	)
	for range max(cfg.Relays, 1) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			n, err := runRelay(relayCtx, store, pub, cfg, writesDone, log)
			mu.Lock()
			defer mu.Unlock()
			restarts += n
			if err != nil && firstErr == nil {
				firstErr = err
				stopRelays()
			}
		}()
	}

	err := placeAll(ctx, cfg, store, nil)
	if err != nil {
		stopRelays()
	}
	close(writesDone)
	wg.Wait()
	if err != nil {
		return 0, err
	}
	return restarts, firstErr
}

// placeAll writes the orders. An injected failure is expected and skipped; any
// other failure ends the run, because its effect on the counts is unknown.
func placeAll(ctx context.Context, cfg Config, store *hookedStore, pub *writerPublisher) error {
	var place func(context.Context, naive.Request) error
	switch cfg.Mode {
	case SaveThenSend, NaiveHang:
		svc := naive.NewService(store, pub)
		place = func(ctx context.Context, r naive.Request) error { _, err := svc.PlaceOrder(ctx, r); return err }
	case SendThenSave:
		svc := naive.NewSendThenSaveService(store, pub)
		place = func(ctx context.Context, r naive.Request) error { _, err := svc.PlaceOrder(ctx, r); return err }
	case Outbox, OutboxHang:
		svc := outbox.NewService(store)
		place = func(ctx context.Context, r naive.Request) error {
			_, err := svc.PlaceOrder(ctx, outbox.Request(r))
			return err
		}
	}
	for i := range cfg.Orders {
		err := timedPlace(ctx, cfg.PlaceTimeout, store, place, catalogue[i%len(catalogue)])
		// An injected hang cut short by a per-call deadline is an outcome to
		// count. One cut short because the run itself is ending is not: stop
		// rather than report a run that did not finish.
		if ctx.Err() != nil {
			return fmt.Errorf("place order %d of %d: %w", i+1, cfg.Orders, ctx.Err())
		}
		if err != nil && !errors.Is(err, ErrInjected) {
			return fmt.Errorf("place order %d of %d: %w", i+1, cfg.Orders, err)
		}
	}
	return nil
}

// timedPlace makes one PlaceOrder call under the optional per-call deadline
// and records how long it took, on the store's clock.
func timedPlace(ctx context.Context, timeout time.Duration, store *hookedStore, place func(context.Context, naive.Request) error, r naive.Request) error {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	start := store.now()
	err := place(ctx, r)
	store.placed(store.now().Sub(start))
	return err
}

// runRelay drains the outbox until the writes are done and the outbox is
// empty, starting a fresh relay immediately each time one is killed. It
// returns how many restarts that took. With several relays, rows another relay
// has claimed count as pending, so each keeps polling until the last batch is
// committed.
//
// A restart costs nothing here. A real supervisor takes seconds to replace a
// dead process, which would add to the measured delay but not change the
// duplicate count.
func runRelay(ctx context.Context, store *hookedStore, pub outbox.Publisher, cfg Config, writesDone <-chan struct{}, log *slog.Logger) (int, error) {
	restarts := 0
	for {
		// Read before draining: if the writes were already done, this drain
		// sees every row they wrote.
		final := isClosed(writesDone)

		relay := outbox.NewRelay(store, pub,
			outbox.WithBatchSize(cfg.BatchSize),
			outbox.WithPollInterval(cfg.PollInterval),
			outbox.WithPassTimeout(cfg.PassTimeout),
			outbox.WithLogger(log))
		crashed, err := drainUntilCrash(ctx, relay)
		switch {
		case ctx.Err() != nil:
			return restarts, ctx.Err()
		case crashed:
			restarts++
			continue
		case err != nil:
			// A real refusal, not an injected one. The rows stay pending and
			// the next pass retries them, as Relay.Run would.
			log.WarnContext(ctx, "relay pass failed; retrying after the poll interval", "err", err)
		case final:
			backlog, err := store.CountPending(ctx)
			if err != nil {
				return restarts, fmt.Errorf("count pending: %w", err)
			}
			if backlog == 0 {
				return restarts, nil
			}
		}

		select {
		case <-ctx.Done():
			return restarts, ctx.Err()
		case <-time.After(cfg.PollInterval):
		}
	}
}

// drainUntilCrash runs one Drain and reports whether relayPublisher killed it.
// Any other panic is not ours, and keeps going.
func drainUntilCrash(ctx context.Context, r *outbox.Relay) (crashed bool, err error) {
	defer func() {
		if v := recover(); v != nil {
			if _, ok := v.(relayCrash); !ok {
				panic(v)
			}
			crashed = true
		}
	}()
	_, err = r.Drain(ctx)
	return false, err
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}
