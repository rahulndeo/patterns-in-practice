// These tests need a real Kafka-compatible broker. They skip unless
// PATTERNS_KAFKA_BROKERS is set, so `make test` stays green without Docker:
//
//	make up && make test-integration
package broker_test

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/broker"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/twmb/franz-go/pkg/kgo"
)

// brokersForTest returns the configured seed brokers, or skips the test.
func brokersForTest(t *testing.T) []string {
	t.Helper()
	raw := os.Getenv("PATTERNS_KAFKA_BROKERS")
	if raw == "" {
		t.Skip("PATTERNS_KAFKA_BROKERS is not set; run `make up && make test-integration`")
	}
	return strings.Split(raw, ",")
}

// A topic per test run, so repeated runs do not read each other's records.
func uniqueTopic(t *testing.T) string {
	t.Helper()
	return "test.orders.placed." + uuid.NewString()
}

func TestPublishReachesTheBroker(t *testing.T) {
	brokers := brokersForTest(t)
	topic := uniqueTopic(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	p, err := broker.Open(ctx, brokers, topic)
	if err != nil {
		t.Fatalf("Open() returned error: %v", err)
	}
	defer p.Close()

	want := order.OrderPlaced{
		EventID:    uuid.NewString(),
		OrderID:    uuid.NewString(),
		CustomerID: "cust-ada",
		SKU:        "SKU-TENT-2P",
		Quantity:   2,
		OccurredAt: time.Now().UTC().Truncate(time.Millisecond),
	}
	if err := p.Publish(ctx, want); err != nil {
		t.Fatalf("Publish() returned error: %v", err)
	}

	// Read the record back: a synchronous produce that returns nil should mean
	// the event is really there, which is the assumption the naive example
	// leans on when it reports the event as delivered.
	consumer, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatalf("creating a consumer returned error: %v", err)
	}
	defer consumer.Close()

	fetches := consumer.PollRecords(ctx, 1)
	if err := fetches.Err(); err != nil {
		t.Fatalf("PollRecords() returned error: %v", err)
	}
	records := fetches.Records()
	if len(records) != 1 {
		t.Fatalf("fetched %d records, want 1", len(records))
	}

	if got := string(records[0].Key); got != want.OrderID {
		t.Errorf("record key = %q, want the order id %q for partitioning", got, want.OrderID)
	}
	var got order.OrderPlaced
	if err := json.Unmarshal(records[0].Value, &got); err != nil {
		t.Fatalf("unmarshalling the record returned error: %v", err)
	}
	if got.EventID != want.EventID || got.OrderID != want.OrderID ||
		got.CustomerID != want.CustomerID || got.SKU != want.SKU || got.Quantity != want.Quantity {
		t.Errorf("consumed %+v, want %+v", got, want)
	}
	if !got.OccurredAt.Equal(want.OccurredAt) {
		t.Errorf("consumed OccurredAt = %v, want %v", got.OccurredAt, want.OccurredAt)
	}
}

func TestPublishFailsWhenTheBrokerIsUnreachable(t *testing.T) {
	brokersForTest(t)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Port 1 has nothing listening on it. This is the failure the naive example
	// cannot recover from once the order row is already committed.
	if _, err := broker.Open(ctx, []string{"127.0.0.1:1"}, "test.unreachable"); err == nil {
		t.Error("Open() succeeded against a closed port, want an error")
	}
}

func TestOpenValidatesItsArguments(t *testing.T) {
	ctx := context.Background()
	if _, err := broker.Open(ctx, nil, "test.topic"); err == nil {
		t.Error("Open() with no brokers succeeded, want an error")
	}
	if _, err := broker.Open(ctx, []string{"127.0.0.1:9092"}, ""); err == nil {
		t.Error("Open() with no topic succeeded, want an error")
	}
}

// A short delivery timeout must not disturb normal publishing. How much it
// actually bounds an outage is a different question, and a measured one: with
// idempotent producing an in-flight record is not safe to fail, so the bound
// can be exceeded. Pinning that down needs the broker stopped mid-run, which
// belongs to the failure-injection increment rather than here.
func TestPublishWithAShortDeliveryTimeout(t *testing.T) {
	brokers := brokersForTest(t)
	topic := uniqueTopic(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	p, err := broker.Open(ctx, brokers, topic, broker.WithDeliveryTimeout(2*time.Second))
	if err != nil {
		t.Fatalf("Open() returned error: %v", err)
	}
	defer p.Close()

	e := order.OrderPlaced{
		EventID:    uuid.NewString(),
		OrderID:    uuid.NewString(),
		CustomerID: "cust-grace",
		SKU:        "SKU-STOVE-MINI",
		Quantity:   1,
		OccurredAt: time.Now().UTC(),
	}
	if err := p.Publish(ctx, e); err != nil {
		t.Fatalf("Publish() returned error: %v", err)
	}
}

func TestDefaultDeliveryTimeoutIsBounded(t *testing.T) {
	// Guards the finding this constant exists for: franz-go retries a buffered
	// record forever when no delivery timeout is set, so an unset default here
	// would silently reintroduce the hang.
	if broker.DefaultDeliveryTimeout <= 0 {
		t.Errorf("DefaultDeliveryTimeout = %v, want a positive bound", broker.DefaultDeliveryTimeout)
	}
}
