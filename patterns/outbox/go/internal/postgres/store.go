// Package postgres stores orders in Postgres. The schema it expects is in
// db/schema, loaded into the container by docker-compose.yml.
package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

// ErrDuplicateOrder reports that the order id is already in the table. It is
// the primary key violation, translated so callers need not know about pgconn.
var ErrDuplicateOrder = errors.New("order already exists")

// uniqueViolation is the Postgres error code for a unique or primary key
// constraint violation.
const uniqueViolation = "23505"

// Store writes orders to the orders table.
type Store struct {
	pool *pgxpool.Pool
}

// Open connects to dsn and verifies the connection before returning. The caller
// must Close the Store.
func Open(ctx context.Context, dsn string) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &Store{pool: pool}, nil
}

// Close releases the connection pool.
func (s *Store) Close() { s.pool.Close() }

// InsertOrder commits o. Once it returns nil the order is durable, which is
// precisely what makes a later publish failure unrecoverable in the naive
// example.
func (s *Store) InsertOrder(ctx context.Context, o order.Order) error {
	const q = `INSERT INTO orders (id, customer_id, sku, quantity, status, placed_at)
	           VALUES ($1, $2, $3, $4, $5, $6)`

	_, err := s.pool.Exec(ctx, q, o.ID, o.CustomerID, o.SKU, o.Quantity, o.Status, o.PlacedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == uniqueViolation {
			return fmt.Errorf("%w: %s", ErrDuplicateOrder, o.ID)
		}
		return fmt.Errorf("insert order %s: %w", o.ID, err)
	}
	return nil
}

// CountOrders returns how many orders are in the table. The experiment compares
// it against how many events reached the broker.
func (s *Store) CountOrders(ctx context.Context) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM orders`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count orders: %w", err)
	}
	return n, nil
}
