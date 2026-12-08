// These tests need a real Postgres with db/schema loaded. They skip unless
// PATTERNS_PG_DSN is set, so `make test` stays green without Docker:
//
//	make up && make test-integration
package postgres

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

// storeForTest opens a Store, or skips the test when no database is configured.
// Rows written through the returned cleanup helper are removed afterwards, so
// the test leaves the table as it found it.
func storeForTest(t *testing.T) (*Store, context.Context) {
	t.Helper()
	dsn := os.Getenv("PATTERNS_PG_DSN")
	if dsn == "" {
		t.Skip("PATTERNS_PG_DSN is not set; run `make up && make test-integration`")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)

	s, err := Open(ctx, dsn)
	if err != nil {
		t.Fatalf("Open() returned error: %v", err)
	}
	t.Cleanup(s.Close)
	return s, ctx
}

// insert writes o and schedules its removal.
func insert(t *testing.T, ctx context.Context, s *Store, o order.Order) error {
	t.Helper()
	t.Cleanup(func() {
		if _, err := s.pool.Exec(context.Background(), `DELETE FROM orders WHERE id = $1`, o.ID); err != nil {
			t.Errorf("cleanup of order %s failed: %v", o.ID, err)
		}
	})
	return s.InsertOrder(ctx, o)
}

func newOrder(t *testing.T) order.Order {
	t.Helper()
	o, err := order.New(uuid.NewString(), "cust-ada", "SKU-TENT-2P", 2, time.Now())
	if err != nil {
		t.Fatalf("order.New() returned error: %v", err)
	}
	return o
}

func TestStoreInsertOrder(t *testing.T) {
	s, ctx := storeForTest(t)

	before, err := s.CountOrders(ctx)
	if err != nil {
		t.Fatalf("CountOrders() returned error: %v", err)
	}

	o := newOrder(t)
	if err := insert(t, ctx, s, o); err != nil {
		t.Fatalf("InsertOrder() returned error: %v", err)
	}

	after, err := s.CountOrders(ctx)
	if err != nil {
		t.Fatalf("CountOrders() returned error: %v", err)
	}
	if after != before+1 {
		t.Errorf("CountOrders() went from %d to %d, want an increase of 1", before, after)
	}

	// Read the row back to confirm the column mapping, including that
	// timestamptz survives the round trip.
	var got order.Order
	err = s.pool.QueryRow(ctx,
		`SELECT id, customer_id, sku, quantity, status, placed_at FROM orders WHERE id = $1`, o.ID,
	).Scan(&got.ID, &got.CustomerID, &got.SKU, &got.Quantity, &got.Status, &got.PlacedAt)
	if err != nil {
		t.Fatalf("reading order %s back returned error: %v", o.ID, err)
	}
	if got.ID != o.ID || got.CustomerID != o.CustomerID || got.SKU != o.SKU ||
		got.Quantity != o.Quantity || got.Status != o.Status {
		t.Errorf("read back %+v, want %+v", got, o)
	}
	// timestamptz keeps microseconds, and pgx drops anything finer when it
	// encodes a time.Time. Linux clocks have nanoseconds (macOS ones don't),
	// so compare at the precision the column can hold.
	if want := o.PlacedAt.Truncate(time.Microsecond); !got.PlacedAt.Equal(want) {
		t.Errorf("read back PlacedAt = %v, want %v", got.PlacedAt, want)
	}
}

func TestStoreRejectsDuplicateID(t *testing.T) {
	s, ctx := storeForTest(t)
	o := newOrder(t)

	if err := insert(t, ctx, s, o); err != nil {
		t.Fatalf("first InsertOrder() returned error: %v", err)
	}
	if err := s.InsertOrder(ctx, o); !errors.Is(err, ErrDuplicateOrder) {
		t.Fatalf("second InsertOrder() error = %v, want ErrDuplicateOrder", err)
	}
}

// The CHECK constraints in db/schema are the database's own guard, independent
// of the validation in package order.
func TestStoreRejectsNonPositiveQuantity(t *testing.T) {
	s, ctx := storeForTest(t)
	o := newOrder(t)
	o.Quantity = 0

	if err := insert(t, ctx, s, o); err == nil {
		t.Fatal("InsertOrder() accepted quantity 0, want the CHECK constraint to reject it")
	}
}

func TestOpenRejectsAnUnreachableDatabase(t *testing.T) {
	if os.Getenv("PATTERNS_PG_DSN") == "" {
		t.Skip("PATTERNS_PG_DSN is not set; run `make up && make test-integration`")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Port 1 has nothing listening on it.
	if _, err := Open(ctx, "postgres://orders:orders@127.0.0.1:1/orders?sslmode=disable"); err == nil {
		t.Error("Open() succeeded against a closed port, want an error")
	}
}
