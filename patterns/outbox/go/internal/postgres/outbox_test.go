// Like store_test.go, these need a real Postgres and skip unless PATTERNS_PG_DSN
// is set. Each test runs in a schema of its own, created from db/schema and
// dropped afterwards. The relay claims the oldest unpublished rows in a table,
// so sharing the real one with `make demo-real` would make the tests depend on
// whatever the demo left behind.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
)

// isolatedStore returns a Store whose connections see only a fresh schema
// holding the tables from db/schema.
func isolatedStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	dsn := os.Getenv("PATTERNS_PG_DSN")
	if dsn == "" {
		t.Skip("PATTERNS_PG_DSN is not set; run `make up && make test-integration`")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)

	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect to postgres: %v", err)
	}
	t.Cleanup(admin.Close)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("drop schema %s: %v", schema, err)
		}
	})

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatalf("connect to postgres in schema %s: %v", schema, err)
	}
	t.Cleanup(pool.Close)

	files, err := filepath.Glob("../../../db/schema/*.sql")
	if err != nil || len(files) == 0 {
		t.Fatalf("find db/schema files: %v (found %d)", err, len(files))
	}
	sort.Strings(files)
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		// No arguments, so pgx sends this over the simple protocol, which
		// accepts a file of several statements.
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", f, err)
		}
	}
	return &Store{pool: pool}, ctx
}

func orderAndEvent(t *testing.T) (order.Order, order.OrderPlaced) {
	t.Helper()
	o := newOrder(t)
	return o, order.PlacedEvent(uuid.NewString(), o)
}

func countPending(t *testing.T, ctx context.Context, s *Store) int {
	t.Helper()
	n, err := s.CountPending(ctx)
	if err != nil {
		t.Fatalf("CountPending() returned error: %v", err)
	}
	return n
}

func TestInsertOrderWithEventWritesBoth(t *testing.T) {
	s, ctx := isolatedStore(t)
	o, e := orderAndEvent(t)

	if err := s.InsertOrderWithEvent(ctx, o, e); err != nil {
		t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
	}
	if n, _ := s.CountOrders(ctx); n != 1 {
		t.Errorf("CountOrders() = %d, want 1", n)
	}
	if n := countPending(t, ctx, s); n != 1 {
		t.Errorf("CountPending() = %d, want 1", n)
	}

	var aggregateID, eventType string
	err := s.pool.QueryRow(ctx, `SELECT aggregate_id, event_type FROM outbox WHERE event_id = $1`, e.EventID).
		Scan(&aggregateID, &eventType)
	if err != nil {
		t.Fatalf("read outbox row back: %v", err)
	}
	if aggregateID != o.ID || eventType != "OrderPlaced" {
		t.Errorf("outbox row = (%q, %q), want (%q, %q)", aggregateID, eventType, o.ID, "OrderPlaced")
	}
}

// The property the whole pattern rests on, checked against the real database:
// when the order insert fails, no event is left behind, and the other way round.
func TestInsertOrderWithEventIsOneTransaction(t *testing.T) {
	s, ctx := isolatedStore(t)
	o, e := orderAndEvent(t)
	if err := s.InsertOrderWithEvent(ctx, o, e); err != nil {
		t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
	}

	if err := s.InsertOrderWithEvent(ctx, o, order.PlacedEvent(uuid.NewString(), o)); !errors.Is(err, ErrDuplicateOrder) {
		t.Errorf("duplicate order: error = %v, want ErrDuplicateOrder", err)
	}
	o2 := newOrder(t)
	if err := s.InsertOrderWithEvent(ctx, o2, order.PlacedEvent(e.EventID, o2)); !errors.Is(err, ErrDuplicateEvent) {
		t.Errorf("duplicate event: error = %v, want ErrDuplicateEvent", err)
	}
	// A CHECK violation on the order, with a valid event.
	o3, e3 := orderAndEvent(t)
	o3.Quantity = 0
	if err := s.InsertOrderWithEvent(ctx, o3, e3); err == nil {
		t.Error("InsertOrderWithEvent() accepted quantity 0, want the CHECK constraint to reject it")
	}

	if n, _ := s.CountOrders(ctx); n != 1 {
		t.Errorf("CountOrders() = %d after three rejected writes, want 1", n)
	}
	if n := countPending(t, ctx, s); n != 1 {
		t.Errorf("CountPending() = %d after three rejected writes, want 1", n)
	}
}

func TestProcessPendingRoundTripsAndRecords(t *testing.T) {
	s, ctx := isolatedStore(t)
	var want []order.OrderPlaced
	for range 3 {
		o, e := orderAndEvent(t)
		if err := s.InsertOrderWithEvent(ctx, o, e); err != nil {
			t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
		}
		want = append(want, e)
	}

	errRefused := errors.New("refused by test")
	n, err := s.ProcessPending(ctx, 10, func(_ context.Context, batch []outbox.Pending) (int, error) {
		if len(batch) != len(want) {
			t.Fatalf("batch has %d events, want %d", len(batch), len(want))
		}
		for i, p := range batch {
			// jsonb reorders keys and timestamptz drops the location; the
			// event must survive both.
			if p.Event.EventID != want[i].EventID || p.Event.OrderID != want[i].OrderID ||
				p.Event.Quantity != want[i].Quantity || !p.Event.OccurredAt.Equal(want[i].OccurredAt) {
				t.Errorf("batch[%d].Event = %+v, want %+v", i, p.Event, want[i])
			}
			if i > 0 && p.Seq <= batch[i-1].Seq {
				t.Errorf("batch is not in seq order: %d after %d", p.Seq, batch[i-1].Seq)
			}
		}
		return 1, errRefused
	})
	if n != 1 || !errors.Is(err, errRefused) {
		t.Fatalf("ProcessPending() = %d, %v; want 1, errRefused", n, err)
	}
	if p := countPending(t, ctx, s); p != 2 {
		t.Errorf("CountPending() = %d, want 2", p)
	}

	var attempts int
	var lastError string
	err = s.pool.QueryRow(ctx, `SELECT attempts, last_error FROM outbox WHERE event_id = $1`, want[1].EventID).
		Scan(&attempts, &lastError)
	if err != nil {
		t.Fatalf("read failed row back: %v", err)
	}
	if attempts != 1 || lastError != errRefused.Error() {
		t.Errorf("failed row = attempts %d, last error %q; want 1, %q", attempts, lastError, errRefused)
	}
}

// A cancelled relay must still record what the broker already acknowledged,
// or a clean shutdown would resend the whole batch.
func TestProcessPendingRecordsAfterCancel(t *testing.T) {
	s, ctx := isolatedStore(t)
	o, e := orderAndEvent(t)
	if err := s.InsertOrderWithEvent(ctx, o, e); err != nil {
		t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
	}

	relayCtx, cancel := context.WithCancel(ctx)
	n, err := s.ProcessPending(relayCtx, 10, func(_ context.Context, batch []outbox.Pending) (int, error) {
		cancel() // shutdown arrives just after the broker's ack
		return len(batch), nil
	})
	if err != nil || n != 1 {
		t.Fatalf("ProcessPending() = %d, %v; want 1, nil", n, err)
	}
	if p := countPending(t, ctx, s); p != 0 {
		t.Errorf("CountPending() = %d, want 0: the acknowledged event was recorded", p)
	}
}

// Two relays on one table split the backlog between them; neither waits on the
// other's locks and no row goes to both.
func TestConcurrentRelaysClaimDisjointRows(t *testing.T) {
	s, ctx := isolatedStore(t)
	const events = 20
	for range events {
		o, e := orderAndEvent(t)
		if err := s.InsertOrderWithEvent(ctx, o, e); err != nil {
			t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
		}
	}

	var (
		mu   sync.Mutex
		seen = map[int64]int{}
		wg   sync.WaitGroup
		// Both relays hold their batch until the other has claimed one, so the
		// claims really do overlap in time.
		claimed = make(chan struct{}, 2)
	)
	for relay := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.ProcessPending(ctx, events/2, func(_ context.Context, batch []outbox.Pending) (int, error) {
				mu.Lock()
				for _, p := range batch {
					seen[p.Seq]++
				}
				mu.Unlock()
				claimed <- struct{}{}
				for len(claimed) < 2 {
					time.Sleep(time.Millisecond)
				}
				return len(batch), nil
			})
			if err != nil {
				t.Errorf("relay %d: ProcessPending() returned error: %v", relay, err)
			}
		}()
	}
	wg.Wait()

	if len(seen) != events {
		t.Errorf("relays claimed %d distinct rows, want %d", len(seen), events)
	}
	for seq, n := range seen {
		if n != 1 {
			t.Errorf("row %d was claimed %d times, want 1", seq, n)
		}
	}
	if p := countPending(t, ctx, s); p != 0 {
		t.Errorf("CountPending() = %d, want 0", p)
	}
}

func TestProcessPendingOnAnEmptyOutbox(t *testing.T) {
	s, ctx := isolatedStore(t)
	n, err := s.ProcessPending(ctx, 10, func(context.Context, []outbox.Pending) (int, error) {
		return 0, fmt.Errorf("publish called with nothing pending")
	})
	if n != 0 || err != nil {
		t.Errorf("ProcessPending() = %d, %v; want 0, nil", n, err)
	}
}

// ADR 0003's database backstop. A publish stuck where the relay's own deadline
// can't reach it (inside the broker client) no longer holds the claim: Postgres
// ends the idle claim transaction, its row lock goes, and another relay takes
// the row. The stuck relay's publish still went out, so the event is delivered
// twice: the duplicate the ADR accepts.
func TestRelayIdleTimeoutReleasesAStuckClaim(t *testing.T) {
	s, ctx := isolatedStore(t)
	s.relayIdleTimeout = 300 * time.Millisecond
	o, e := orderAndEvent(t)
	if err := s.InsertOrderWithEvent(ctx, o, e); err != nil {
		t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
	}

	claimed := make(chan struct{})
	stuck := make(chan error, 1)
	go func() {
		_, err := s.ProcessPending(ctx, 10, func(_ context.Context, batch []outbox.Pending) (int, error) {
			close(claimed)
			time.Sleep(2 * time.Second) // ignores ctx, like a record stuck in the client
			return len(batch), nil
		})
		stuck <- err
	}()
	<-claimed
	time.Sleep(time.Second) // well past the 300ms idle timeout

	var second []outbox.Pending
	n, err := s.ProcessPending(ctx, 10, func(_ context.Context, batch []outbox.Pending) (int, error) {
		second = batch
		return len(batch), nil
	})
	if err != nil || n != 1 {
		t.Fatalf("second relay: ProcessPending() = %d, %v; want 1, nil: Postgres should have ended the stuck claim", n, err)
	}
	if second[0].Event.EventID != e.EventID {
		t.Errorf("second relay claimed event %s, want %s", second[0].Event.EventID, e.EventID)
	}
	if err := <-stuck; err == nil {
		t.Error("stuck relay: ProcessPending() returned nil, want an error: its session was ended under it")
	}
	if p := countPending(t, ctx, s); p != 0 {
		t.Errorf("CountPending() = %d, want 0", p)
	}
}

// The relay idle timeout is set per claim transaction, so the connections the
// writers share with the relay keep the server's setting.
func TestRelayIdleTimeoutIsLocalToTheClaim(t *testing.T) {
	s, ctx := isolatedStore(t)
	s.relayIdleTimeout = 30 * time.Second
	o, e := orderAndEvent(t)
	if err := s.InsertOrderWithEvent(ctx, o, e); err != nil {
		t.Fatalf("InsertOrderWithEvent() returned error: %v", err)
	}

	if _, err := s.ProcessPending(ctx, 10, func(_ context.Context, batch []outbox.Pending) (int, error) {
		return len(batch), nil
	}); err != nil {
		t.Fatalf("ProcessPending() returned error: %v", err)
	}

	for range 4 { // every pooled connection the claim may have used
		var outside string
		if err := s.pool.QueryRow(ctx, `SHOW idle_in_transaction_session_timeout`).Scan(&outside); err != nil {
			t.Fatalf("show outside: %v", err)
		}
		if outside != "0" {
			t.Errorf("outside a claim the setting is %q, want the server default 0", outside)
		}
	}
}
