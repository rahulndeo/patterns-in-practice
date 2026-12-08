// Command experiment places orders in one of three ways, fails each at its
// worst point at a chosen rate, and reconciles the orders Postgres committed
// against the events a consumer received from Redpanda.
//
// Every run gets a Postgres schema and a topic of its own, so runs cannot see
// each other's rows or records, and both are dropped at the end unless -keep is
// set. Each run appends one row to a CSV file. EXPERIMENTS.md, next to the
// Makefile, explains the modes, the columns and how to reproduce a sweep:
//
//	cd patterns/outbox && make up schema
//	make experiment MODE=outbox ORDERS=10000 FAIL_RATE=0.01 BATCH=100 SEED=1
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/broker"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/experiment"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/outbox"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/postgres"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "experiment: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	dsn := flag.String("dsn", os.Getenv("PATTERNS_PG_DSN"), "Postgres DSN (env PATTERNS_PG_DSN)")
	brokers := flag.String("brokers", os.Getenv("PATTERNS_KAFKA_BROKERS"),
		"comma-separated Kafka seed brokers (env PATTERNS_KAFKA_BROKERS)")
	modeFlag := flag.String("mode", string(experiment.Outbox), "save-then-send, send-then-save, naive-hang, outbox or outbox-hang")
	orders := flag.Int("orders", 10000, "how many orders to place")
	failRate := flag.Float64("fail-rate", 0.01, "probability of failing at the mode's injection point, once per publish: per order in the naive modes, per relay publish in the outbox modes")
	batch := flag.Int("batch", outbox.DefaultBatchSize, "relay batch size (outbox modes)")
	poll := flag.Duration("poll-interval", outbox.DefaultPollInterval, "relay poll interval (outbox modes)")
	relays := flag.Int("relays", 1, "relays draining the outbox side by side (outbox modes)")
	hang := flag.Duration("hang", 5*time.Second, "how long an injected broker hang lasts (naive-hang, outbox-hang)")
	placeTimeout := flag.Duration("place-timeout", 0, "deadline on each PlaceOrder call, as a request handler might set; 0 sets none, like the services themselves")
	passTimeout := flag.Duration("pass-timeout", 0, "relay deadline on each pass (outbox modes); 0 sets none, as in increment 3. The relay's own default is outbox.DefaultPassTimeout")
	relayIdleTimeout := flag.Duration("relay-idle-timeout", 0, "idle_in_transaction_session_timeout on the relay's claim (outbox modes); 0 sets none, as in increment 3. The store's own default is postgres.DefaultRelayIdleTimeout")
	seed := flag.Int64("seed", 1, "seed for the failure injector's RNG")
	results := flag.String("results", "results/results.csv", "CSV file to append this run's row to; its directory must exist")
	schemaDir := flag.String("schema-dir", "db/schema", "directory of schema files to load into the run's own Postgres schema")
	consumeTimeout := flag.Duration("consume-timeout", time.Minute, "how long to wait after the last write for the consumer to catch up")
	timeout := flag.Duration("timeout", 30*time.Minute, "overall deadline for the run")
	keep := flag.Bool("keep", false, "keep the run's Postgres schema and topic for inspection")
	flag.Parse()

	mode, err := experiment.ParseMode(*modeFlag)
	if err != nil {
		return err
	}
	if *dsn == "" || *brokers == "" {
		return fmt.Errorf("-dsn and -brokers are required (or PATTERNS_PG_DSN and PATTERNS_KAFKA_BROKERS); start them with `make up schema`")
	}
	if mode == experiment.Outbox && *failRate >= 1 {
		// Every relay would die on its first publish and roll back, forever.
		return fmt.Errorf("-fail-rate must be below 1 in outbox mode, got %v", *failRate)
	}
	inj, err := experiment.NewInjector(mode.Point(), *failRate, *seed)
	if err != nil {
		return err
	}
	cfg := experiment.Config{
		Mode: mode, Orders: *orders, BatchSize: *batch, PollInterval: *poll, ConsumeTimeout: *consumeTimeout,
		Relays: *relays, Hang: *hang, PlaceTimeout: *placeTimeout,
		PassTimeout: *passTimeout, RelayIdleTimeout: *relayIdleTimeout,
	}
	if *relays < 1 {
		return fmt.Errorf("-relays must be at least 1, got %d", *relays)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	runID, err := newRunID()
	if err != nil {
		return err
	}
	topic := "experiment.orders.placed." + runID
	fmt.Printf("run %s: mode %s, %d orders, fail rate %v, seed %d", runID, mode, *orders, *failRate, *seed)
	if mode.HasRelay() {
		fmt.Printf(", batch %d, poll %s, %d relay(s)", *batch, *poll, *relays)
	}
	if mode.Hangs() {
		fmt.Printf(", hang %s", *hang)
	}
	if *placeTimeout > 0 {
		fmt.Printf(", place timeout %s", *placeTimeout)
	}
	if mode.HasRelay() && *passTimeout > 0 {
		fmt.Printf(", pass timeout %s", *passTimeout)
	}
	if mode.HasRelay() && *relayIdleTimeout > 0 {
		fmt.Printf(", relay idle timeout %s", *relayIdleTimeout)
	}
	fmt.Println()

	db, err := openRunSchema(ctx, *dsn, "exp_"+runID, *schemaDir)
	if err != nil {
		return err
	}
	defer db.close(*keep)

	store, err := postgres.Open(ctx, db.dsn, postgres.WithRelayIdleTimeout(*relayIdleTimeout))
	if err != nil {
		return fmt.Errorf("open store in schema %s: %w", db.schema, err)
	}
	defer store.Close()

	seeds := strings.Split(*brokers, ",")
	if err := createTopic(ctx, seeds, topic); err != nil {
		return err
	}
	if !*keep {
		defer deleteTopic(seeds, topic)
	}

	// The consumer starts, at the beginning of the empty topic, before the
	// first write, so no delivery is missed or measured late for want of it.
	consumer, err := startConsumer(ctx, seeds, topic)
	if err != nil {
		return err
	}
	defer consumer.close()

	pub, err := broker.Open(ctx, seeds, topic)
	if err != nil {
		return fmt.Errorf("open publisher: %w", err)
	}
	defer pub.Close()

	started := time.Now()
	res, err := experiment.Run(ctx, cfg, experiment.Deps{
		Store:             store,
		Publisher:         pub,
		Consumer:          consumer,
		Injector:          inj,
		CommittedOrderIDs: db.orderIDs,
		Log:               slog.Default(),
	})
	if err != nil {
		return err
	}
	report(res, time.Since(started))

	row := experiment.Row{Timestamp: time.Now(), RunID: runID, Config: cfg, FailRate: *failRate, Seed: *seed, Result: res}
	if err := experiment.AppendCSV(*results, row); err != nil {
		return err
	}
	fmt.Printf("\nappended to %s\n", *results)
	if res.ConsumeTimedOut {
		return fmt.Errorf("consumer received %d of %d acknowledged events within %s; the row is marked consume_timed_out",
			res.Deliveries, res.Acked, *consumeTimeout)
	}
	return nil
}

func report(res experiment.Result, took time.Duration) {
	fmt.Printf("\nfailures injected:   %d\n", res.Injected)
	if res.Restarts > 0 {
		fmt.Printf("relay restarts:      %d\n", res.Restarts)
	}
	if res.Hangs > 0 {
		fmt.Printf("broker hangs:        %d\n", res.Hangs)
	}
	fmt.Printf("longest PlaceOrder:  %s  (how long one caller waited)\n", res.LongestPlaceOrder)
	if res.LongestClaim > 0 {
		fmt.Printf("longest claim held:  %s  (claim to commit or rollback, one relay pass)\n", res.LongestClaim)
	}
	fmt.Printf("orders committed:    %d\n", res.Committed)
	fmt.Printf("broker acks:         %d\n", res.Acked)
	fmt.Printf("deliveries consumed: %d\n", res.Deliveries)
	fmt.Printf("lost:                %d  (committed, never consumed)\n", res.Lost)
	fmt.Printf("ghost:               %d  (consumed, never committed)\n", res.Ghost)
	fmt.Printf("duplicate:           %d  (extra deliveries of an event already consumed)\n", res.Duplicate)
	for _, q := range []struct {
		label string
		p     float64
	}{{"p50", 50}, {"p99", 99}, {"max", 100}} {
		if d, ok := experiment.Percentile(res.Delays, q.p); ok {
			fmt.Printf("%s commit->consume: %s\n", q.label, d)
		} else {
			fmt.Printf("%s commit->consume: n/a (nothing delivered)\n", q.label)
		}
	}
	fmt.Printf("took:                %s\n", took.Round(time.Millisecond))
}

// newRunID returns 16 random hex characters. It names the run's schema and
// topic, so it must be a valid unquoted Postgres identifier suffix.
func newRunID() (string, error) {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return "", fmt.Errorf("generate run id: %w", err)
	}
	return hex.EncodeToString(b), nil
}
