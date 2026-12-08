// Package postgres stores orders, and their outbox rows, in Postgres. The schema
// it expects is in db/schema, loaded into the container by docker-compose.yml.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
)

// ErrDuplicateOrder reports that the order id is already in the table. It is
// the primary key violation, translated so callers need not know about pgconn.
var ErrDuplicateOrder = errors.New("order already exists")

// ErrDuplicateEvent reports that the event id is already in the outbox.
var ErrDuplicateEvent = errors.New("event already in the outbox")

// eventTypeOrderPlaced is the outbox.event_type for order.OrderPlaced.
const eventTypeOrderPlaced = "OrderPlaced"

// bookkeepingTimeout bounds the writes that record what the relay published.
// They run even if the relay's context was cancelled mid-batch: the broker
// already has those events, and failing to record that only means sending them
// again.
const bookkeepingTimeout = 5 * time.Second

// execer is the part of a pool or a transaction that the inserts need.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// uniqueViolation is the Postgres error code for a unique or primary key
// constraint violation.
const uniqueViolation = "23505"

// DefaultRelayIdleTimeout is the database's own bound on a relay's claim: how
// long the claim transaction may sit idle while the relay waits on the broker
// before Postgres ends the session and releases its row locks. It backs up the
// relay's pass deadline for the case that deadline cannot reach, a publish
// stuck inside the broker client. See docs/adr/0003.
const DefaultRelayIdleTimeout = 60 * time.Second

// Store writes orders to the orders table.
type Store struct {
	pool *pgxpool.Pool
	// relayIdleTimeout, when positive, is set as
	// idle_in_transaction_session_timeout on each claim transaction.
	relayIdleTimeout time.Duration
}

// Option configures a Store.
type Option func(*Store)

// WithRelayIdleTimeout sets the claim transaction's
// idle_in_transaction_session_timeout. When it fires, Postgres ends the relay's
// session: the claim rolls back, its rows are offered again, and any of them
// the broker already acknowledged are sent twice. Zero or a negative value
// leaves the server's setting alone, which is off by default.
func WithRelayIdleTimeout(d time.Duration) Option {
	return func(s *Store) {
		s.relayIdleTimeout = max(d, 0)
	}
}

// Open connects to dsn and verifies the connection before returning. The caller
// must Close the Store.
func Open(ctx context.Context, dsn string, opts ...Option) (*Store, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("connect to postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	s := &Store{pool: pool, relayIdleTimeout: DefaultRelayIdleTimeout}
	for _, opt := range opts {
		opt(s)
	}
	return s, nil
}

// Close releases the connection pool.
func (s *Store) Close() { s.pool.Close() }

// InsertOrder commits o. Once it returns nil the order is durable, which is
// precisely what makes a later publish failure unrecoverable in the naive
// example.
func (s *Store) InsertOrder(ctx context.Context, o order.Order) error {
	return insertOrder(ctx, s.pool, o)
}

func insertOrder(ctx context.Context, db execer, o order.Order) error {
	const q = `INSERT INTO orders (id, customer_id, sku, quantity, status, placed_at)
	           VALUES ($1, $2, $3, $4, $5, $6)`

	_, err := db.Exec(ctx, q, o.ID, o.CustomerID, o.SKU, o.Quantity, o.Status, o.PlacedAt)
	if isUniqueViolation(err) {
		return fmt.Errorf("%w: %s", ErrDuplicateOrder, o.ID)
	}
	if err != nil {
		return fmt.Errorf("insert order %s: %w", o.ID, err)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == uniqueViolation
}

// InsertOrderWithEvent commits o and its outbox row in one transaction, which
// is the whole of the outbox pattern on the write side.
func (s *Store) InsertOrderWithEvent(ctx context.Context, o order.Order, e order.OrderPlaced) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal event %s: %w", e.EventID, err)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// The order row goes first. outbox.seq is assigned when the outbox
		// insert runs, so taking the lock on the order's row before it means a
		// second transaction for the same order waits, then gets a later seq.
		// Reversing these two would let one order's events commit out of seq
		// order, once an order has more than one event.
		if err := insertOrder(ctx, tx, o); err != nil {
			return err
		}
		const q = `INSERT INTO outbox (event_id, aggregate_id, event_type, payload)
		           VALUES ($1, $2, $3, $4)`
		_, err := tx.Exec(ctx, q, e.EventID, e.PartitionKey(), eventTypeOrderPlaced, string(payload))
		if isUniqueViolation(err) {
			return fmt.Errorf("%w: %s", ErrDuplicateEvent, e.EventID)
		}
		if err != nil {
			return fmt.Errorf("insert outbox event %s: %w", e.EventID, err)
		}
		return nil
	})
}

// ProcessPending implements outbox.RelayStore.
//
// The batch is claimed with FOR UPDATE SKIP LOCKED, so a second relay pointed
// at the same table takes the next rows instead of waiting or double-sending.
// The row locks, and the transaction, stay open while publish talks to the
// broker. That keeps the claim simple (docs/adr/0002). Two things bound how
// long a slow broker can hold it (docs/adr/0003): the relay's pass deadline,
// which arrives here as ctx, and the relay idle timeout set below, which ends
// the session from the database side if publish never returns.
func (s *Store) ProcessPending(ctx context.Context, limit int, publish outbox.PublishFunc) (int, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin relay transaction: %w", err)
	}
	// After a commit this is a no-op.
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if s.relayIdleTimeout > 0 {
		// is_local = true: the setting ends with this transaction, so the
		// writers that share the pool are not affected.
		const q = `SELECT set_config('idle_in_transaction_session_timeout', $1, true)`
		if _, err := tx.Exec(ctx, q, strconv.FormatInt(s.relayIdleTimeout.Milliseconds(), 10)); err != nil {
			return 0, fmt.Errorf("set relay idle timeout: %w", err)
		}
	}

	batch, err := claim(ctx, tx, limit)
	if err != nil || len(batch) == 0 {
		return 0, err
	}

	n, pubErr := publish(ctx, batch)
	n = max(0, min(n, len(batch)))

	bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer cancel()
	if err := record(bctx, tx, batch, n, pubErr); err != nil {
		return 0, errors.Join(err, pubErr)
	}
	if err := tx.Commit(bctx); err != nil {
		return 0, errors.Join(fmt.Errorf("commit relay transaction: %w", err), pubErr)
	}
	return n, pubErr
}

func claim(ctx context.Context, tx pgx.Tx, limit int) ([]outbox.Pending, error) {
	const q = `SELECT seq, payload, attempts FROM outbox
	           WHERE published_at IS NULL
	           ORDER BY seq
	           LIMIT $1
	           FOR UPDATE SKIP LOCKED`
	rows, err := tx.Query(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("claim outbox batch: %w", err)
	}
	defer rows.Close()

	var batch []outbox.Pending
	for rows.Next() {
		var p outbox.Pending
		var payload []byte
		if err := rows.Scan(&p.Seq, &payload, &p.Attempts); err != nil {
			return nil, fmt.Errorf("scan outbox row: %w", err)
		}
		if err := json.Unmarshal(payload, &p.Event); err != nil {
			// A row that will never decode would block every row behind it.
			// Failing loudly is the honest choice for an example; a deployed
			// relay would move it to a dead-letter table.
			return nil, fmt.Errorf("decode outbox row seq %d: %w", p.Seq, err)
		}
		batch = append(batch, p)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read outbox batch: %w", err)
	}
	return batch, nil
}

func record(ctx context.Context, tx pgx.Tx, batch []outbox.Pending, n int, pubErr error) error {
	if n > 0 {
		seqs := make([]int64, n)
		for i, p := range batch[:n] {
			seqs[i] = p.Seq
		}
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE seq = ANY($1)`, seqs); err != nil {
			return fmt.Errorf("mark %d outbox rows published: %w", n, err)
		}
	}
	if pubErr != nil && n < len(batch) {
		const q = `UPDATE outbox SET attempts = attempts + 1, last_error = $2 WHERE seq = $1`
		if _, err := tx.Exec(ctx, q, batch[n].Seq, pubErr.Error()); err != nil {
			return fmt.Errorf("record failed attempt on outbox row %d: %w", batch[n].Seq, err)
		}
	}
	return nil
}

// CountPending returns how many outbox rows the broker has not acknowledged:
// the relay's backlog, and the number to alert on.
func (s *Store) CountPending(ctx context.Context) (int, error) {
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count pending outbox rows: %w", err)
	}
	return n, nil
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
