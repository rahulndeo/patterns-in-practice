// Command naive-dual-write places orders the naive way — commit the row, then
// publish the event — and reports whether the database and the broker still
// agree at the end.
//
// With no flags it runs entirely in memory, so it works straight after a clone.
// Point it at the containers from ../docker-compose.yml to run it for real
// (from patterns/outbox/, `make demo-real` does the same thing):
//
//	cd patterns/outbox && make up
//	go -C go run ./cmd/naive-dual-write \
//	  -dsn='postgres://orders:orders@localhost:5432/orders?sslmode=disable' \
//	  -brokers=localhost:9092
//
// On a healthy laptop both writes succeed every time and the counts match. That
// is the point: the window between the two writes is invisible until something
// fails inside it. Increment 3 fails things inside it on purpose.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/broker"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/naive"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/postgres"
)

// orderStore is what this command needs of a store: the write the service
// makes, plus a count to compare against the broker.
type orderStore interface {
	naive.OrderStore
	CountOrders(ctx context.Context) (int, error)
}

// catalogue is obviously fake outdoor-gear stock, cycled to fill a run.
var catalogue = []naive.Request{
	{CustomerID: "cust-ada", SKU: "SKU-TENT-2P", Quantity: 1},
	{CustomerID: "cust-grace", SKU: "SKU-STOVE-MINI", Quantity: 2},
	{CustomerID: "cust-alan", SKU: "SKU-MAP-TORRIDON", Quantity: 3},
	{CustomerID: "cust-ada", SKU: "SKU-BOOT-W8", Quantity: 1},
	{CustomerID: "cust-katherine", SKU: "SKU-LAMP-USB", Quantity: 4},
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "naive-dual-write: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	dsn := flag.String("dsn", os.Getenv("PATTERNS_PG_DSN"),
		"Postgres DSN; empty runs against an in-memory store (env PATTERNS_PG_DSN)")
	brokers := flag.String("brokers", os.Getenv("PATTERNS_KAFKA_BROKERS"),
		"comma-separated Kafka seed brokers; empty runs against an in-memory publisher (env PATTERNS_KAFKA_BROKERS)")
	topic := flag.String("topic", "orders.placed", "topic to publish OrderPlaced events to")
	count := flag.Int("orders", len(catalogue), "how many orders to place")
	timeout := flag.Duration("timeout", 30*time.Second, "overall deadline for the run")
	deliveryTimeout := flag.Duration("delivery-timeout", broker.DefaultDeliveryTimeout,
		"how long the broker client retries one event before reporting it lost")
	flag.Parse()

	if *count < 1 {
		return fmt.Errorf("-orders must be at least 1, got %d", *count)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	store, closeStore, err := openStore(ctx, *dsn)
	if err != nil {
		return err
	}
	defer closeStore()

	pub, publishedCount, closePub, err := openPublisher(ctx, *brokers, *topic, *deliveryTimeout)
	if err != nil {
		return err
	}
	defer closePub()

	before, err := store.CountOrders(ctx)
	if err != nil {
		return fmt.Errorf("count orders before the run: %w", err)
	}

	svc := naive.NewService(store, pub)
	var placed, lost int
	for i := range *count {
		req := catalogue[i%len(catalogue)]
		o, err := svc.PlaceOrder(ctx, req)
		switch {
		case errors.Is(err, naive.ErrEventLost):
			lost++
			fmt.Printf("LOST      order %s (%s x%d) committed, event never published: %v\n",
				o.ID, req.SKU, req.Quantity, err)
		case err != nil:
			return fmt.Errorf("place order %d of %d: %w", i+1, *count, err)
		default:
			placed++
			fmt.Printf("placed    order %s (%s x%d) for %s\n", o.ID, req.SKU, req.Quantity, req.CustomerID)
		}
	}

	after, err := store.CountOrders(ctx)
	if err != nil {
		return fmt.Errorf("count orders after the run: %w", err)
	}

	fmt.Printf("\nrows committed this run: %d (table now holds %d)\n", after-before, after)
	fmt.Printf("events published:        %d\n", publishedCount())
	fmt.Printf("orders with no event:    %d\n", lost)

	if lost > 0 {
		return fmt.Errorf("%d of %d orders are committed with nobody downstream to hear about them", lost, *count)
	}
	fmt.Println("\nBoth writes succeeded every time. Nothing failed in the window between\nthem, which is the only reason the two sides agree.")
	return nil
}

// openStore returns a Postgres store when a DSN is given, and an in-memory one
// otherwise.
func openStore(ctx context.Context, dsn string) (orderStore, func(), error) {
	if dsn == "" {
		fmt.Println("store:     in-memory (pass -dsn to use Postgres)")
		return memory.NewStore(), func() {}, nil
	}
	s, err := postgres.Open(ctx, dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("open store: %w", err)
	}
	fmt.Println("store:     postgres")
	return s, s.Close, nil
}

// openPublisher returns a broker publisher when seed brokers are given, and an
// in-memory one otherwise. The returned func reports how many events the
// publisher accepted, which the in-memory one can answer exactly and the real
// one can only answer by counting its own successful acks.
func openPublisher(ctx context.Context, brokers, topic string, deliveryTimeout time.Duration) (naive.EventPublisher, func() int, func(), error) {
	if brokers == "" {
		fmt.Printf("publisher: in-memory (pass -brokers to use a broker), topic %q unused\n", topic)
		p := memory.NewPublisher()
		return p, func() int { return len(p.Events()) }, func() {}, nil
	}

	p, err := broker.Open(ctx, strings.Split(brokers, ","), topic, broker.WithDeliveryTimeout(deliveryTimeout))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open publisher: %w", err)
	}
	fmt.Printf("publisher: kafka at %s, topic %s, delivery timeout %s\n", brokers, topic, deliveryTimeout)
	counted := &countingPublisher{inner: p}
	return counted, counted.count, p.Close, nil
}

// countingPublisher tallies the events the broker acknowledged.
type countingPublisher struct {
	inner naive.EventPublisher
	acked int
}

func (p *countingPublisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	if err := p.inner.Publish(ctx, e); err != nil {
		return err
	}
	p.acked++
	return nil
}

func (p *countingPublisher) count() int { return p.acked }
