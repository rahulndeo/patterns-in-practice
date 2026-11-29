// Command outbox-relay places orders through the transactional outbox, runs the
// relay until the outbox is drained, and reports whether the database and the
// broker agree at the end.
//
// It is the counterpart of naive-dual-write, with one addition: -fail-publishes
// makes the broker refuse the first N publishes, the way an outage would. The
// naive demo has no flag like that because it would only print LOST; here the
// orders still succeed, the relay retries, and the counts still match.
//
// With no flags it runs entirely in memory. From patterns/outbox/:
//
//	make demo-outbox                       # in memory
//	make up schema demo-outbox-real        # against Postgres and Redpanda
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/broker"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/memory"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/postgres"
)

// store is what this command needs: the write the service makes, the relay's
// claim, and counts to report.
type store interface {
	outbox.Store
	outbox.RelayStore
	CountOrders(ctx context.Context) (int, error)
	CountPending(ctx context.Context) (int, error)
}

// catalogue is obviously fake outdoor-gear stock, cycled to fill a run.
var catalogue = []outbox.Request{
	{CustomerID: "cust-ada", SKU: "SKU-TENT-2P", Quantity: 1},
	{CustomerID: "cust-grace", SKU: "SKU-STOVE-MINI", Quantity: 2},
	{CustomerID: "cust-alan", SKU: "SKU-MAP-TORRIDON", Quantity: 3},
	{CustomerID: "cust-ada", SKU: "SKU-BOOT-W8", Quantity: 1},
	{CustomerID: "cust-katherine", SKU: "SKU-LAMP-USB", Quantity: 4},
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "outbox-relay: %v\n", err)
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
	failPublishes := flag.Int("fail-publishes", 3, "how many publishes the broker refuses before it recovers")
	interval := flag.Duration("interval", 200*time.Millisecond, "relay poll interval")
	timeout := flag.Duration("timeout", 30*time.Second, "overall deadline for the run")
	flag.Parse()

	if *count < 1 {
		return fmt.Errorf("-orders must be at least 1, got %d", *count)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	st, closeStore, err := openStore(ctx, *dsn)
	if err != nil {
		return err
	}
	defer closeStore()

	inner, closePub, err := openPublisher(ctx, *brokers, *topic)
	if err != nil {
		return err
	}
	defer closePub()
	pub := &outagePublisher{inner: inner, refuse: *failPublishes}

	ordersBefore, err := st.CountOrders(ctx)
	if err != nil {
		return fmt.Errorf("count orders before the run: %w", err)
	}

	// Write side. The broker is never consulted, so its outage cannot fail an
	// order.
	svc := outbox.NewService(st)
	for i := range *count {
		req := catalogue[i%len(catalogue)]
		o, err := svc.PlaceOrder(ctx, req)
		if err != nil {
			return fmt.Errorf("place order %d of %d: %w", i+1, *count, err)
		}
		fmt.Printf("placed    order %s (%s x%d) for %s, event in the outbox\n", o.ID, req.SKU, req.Quantity, req.CustomerID)
	}

	// Relay side, one pass at a time so each refusal is visible. A deployed
	// relay calls Relay.Run and logs instead.
	fmt.Printf("\nrelay: broker will refuse the first %d publishes\n", *failPublishes)
	relay := outbox.NewRelay(st, pub)
	for {
		n, err := relay.Drain(ctx)
		backlog, cerr := st.CountPending(ctx)
		if cerr != nil {
			return fmt.Errorf("count pending: %w", cerr)
		}
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("gave up with %d events still in the outbox: %w", backlog, ctx.Err())
		case err != nil:
			fmt.Printf("relay:    published %d, then the broker refused one; %d waiting (%v)\n", n, backlog, err)
		default:
			fmt.Printf("relay:    published %d; %d waiting\n", n, backlog)
		}
		if backlog == 0 {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(*interval):
		}
	}

	ordersAfter, err := st.CountOrders(ctx)
	if err != nil {
		return fmt.Errorf("count orders after the run: %w", err)
	}
	committed, published := ordersAfter-ordersBefore, pub.acked()
	fmt.Printf("\nrows committed this run: %d (table now holds %d)\n", committed, ordersAfter)
	fmt.Printf("events published:        %d\n", published)
	fmt.Printf("publishes refused:       %d\n", pub.refused())

	if published < committed {
		return fmt.Errorf("%d orders have no event yet", committed-published)
	}
	fmt.Println("\nThe broker refused events and every order still has its event. A count above\nthe rows committed would mean an event from an earlier run was still waiting,\nor that a relay died after an ack and sent one twice: duplicates, never gaps.")
	return nil
}

// openStore returns a Postgres store when a DSN is given, and an in-memory one
// otherwise.
func openStore(ctx context.Context, dsn string) (store, func(), error) {
	if dsn == "" {
		fmt.Println("store:     in-memory (pass -dsn to use Postgres)")
		return memory.NewStore(), func() {}, nil
	}
	s, err := postgres.Open(ctx, dsn)
	if err != nil {
		return nil, nil, fmt.Errorf("open store: %w", err)
	}
	if _, err := s.CountPending(ctx); err != nil {
		s.Close()
		return nil, nil, fmt.Errorf("%w (has db/schema/0002_outbox.sql been applied? `make schema`)", err)
	}
	fmt.Println("store:     postgres")
	return s, s.Close, nil
}

func openPublisher(ctx context.Context, brokers, topic string) (outbox.Publisher, func(), error) {
	if brokers == "" {
		fmt.Printf("publisher: in-memory (pass -brokers to use a broker), topic %q unused\n", topic)
		return memory.NewPublisher(), func() {}, nil
	}
	p, err := broker.Open(ctx, strings.Split(brokers, ","), topic)
	if err != nil {
		return nil, nil, fmt.Errorf("open publisher: %w", err)
	}
	fmt.Printf("publisher: kafka at %s, topic %s\n", brokers, topic)
	return p, p.Close, nil
}

// errOutage is what outagePublisher returns while it is refusing events.
var errOutage = errors.New("broker unavailable (simulated)")

// outagePublisher refuses its first few publishes, then passes the rest
// through, counting both.
type outagePublisher struct {
	inner  outbox.Publisher
	mu     sync.Mutex
	refuse int
	nAcked int
	nRefus int
}

func (p *outagePublisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	p.mu.Lock()
	if p.nRefus < p.refuse {
		p.nRefus++
		p.mu.Unlock()
		return errOutage
	}
	p.mu.Unlock()

	if err := p.inner.Publish(ctx, e); err != nil {
		return err
	}
	p.mu.Lock()
	p.nAcked++
	p.mu.Unlock()
	return nil
}

func (p *outagePublisher) acked() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nAcked
}

func (p *outagePublisher) refused() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.nRefus
}
