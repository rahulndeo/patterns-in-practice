// Package broker publishes domain events to a Kafka-compatible broker. The
// local one is Redpanda, started by docker-compose.yml.
package broker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/twmb/franz-go/pkg/kgo"
)

// DefaultDeliveryTimeout is a best-effort bound on how long the client keeps
// retrying one record before failing it. Left at the franz-go default, a
// buffered record is retried indefinitely.
//
// Measured against a broker killed mid-run, this bound is weaker than it looks,
// and the reason is worth stating plainly because it sharpens the case for the
// outbox rather than weakening it:
//
//   - franz-go produces idempotently by default, and a record whose produce
//     request has already been sent is "not safe to fail" — the client cannot
//     know whether the broker applied it, so failing it locally would risk
//     duplicates and break sequence numbering. Neither this timeout nor a
//     cancelled context will cut such a record loose.
//   - The timeout is only evaluated before a request is written or after a
//     response arrives. While the broker is unreachable there is no response to
//     act on, so the clock has nowhere to tick.
//
// So a producer configured for correctness — idempotent, acks from every in-sync
// replica — does not report a lost event. It blocks, holding a caller that has
// already committed its order row. The naive dual write therefore fails worse
// than "sometimes the event goes missing": under the settings a careful team
// would actually choose, it stops answering. Increment 3 measures that.
const DefaultDeliveryTimeout = 10 * time.Second

// Publisher sends OrderPlaced events to one topic.
type Publisher struct {
	client *kgo.Client
	topic  string
}

// Option overrides a Publisher default.
type Option func(*options)

type options struct {
	deliveryTimeout time.Duration
}

// WithDeliveryTimeout bounds redelivery of a single record. A non-positive
// value restores the franz-go default of retrying forever. Read
// DefaultDeliveryTimeout before relying on either: the bound does not apply to
// a record that is already in flight.
func WithDeliveryTimeout(d time.Duration) Option {
	return func(o *options) { o.deliveryTimeout = d }
}

// Open connects to the seed brokers and verifies the connection before
// returning. The caller must Close the Publisher.
func Open(ctx context.Context, brokers []string, topic string, opts ...Option) (*Publisher, error) {
	if len(brokers) == 0 {
		return nil, fmt.Errorf("no seed brokers given")
	}
	if topic == "" {
		return nil, fmt.Errorf("no topic given")
	}

	cfg := options{deliveryTimeout: DefaultDeliveryTimeout}
	for _, opt := range opts {
		opt(&cfg)
	}

	client, err := kgo.NewClient(
		kgo.RecordDeliveryTimeout(cfg.deliveryTimeout),
		kgo.SeedBrokers(brokers...),
		kgo.DefaultProduceTopic(topic),
		// Acknowledge only once every in-sync replica has the record. A weaker
		// setting would add a second way to lose the event, on top of the one
		// this example is about.
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.ProducerBatchMaxBytes(1<<20),
		// Let the broker create the topic on first produce, which keeps the
		// demo to one command. A real deployment would provision the topic
		// deliberately, with partition count and retention chosen rather than
		// defaulted, and leave this off so a typo in a topic name fails loudly.
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka client: %w", err)
	}
	if err := client.Ping(ctx); err != nil {
		client.Close()
		return nil, fmt.Errorf("ping brokers %v: %w", brokers, err)
	}
	return &Publisher{client: client, topic: topic}, nil
}

// Close flushes buffered records and shuts the client down.
func (p *Publisher) Close() { p.client.Close() }

// Publish sends e and waits for the broker to acknowledge it. It is synchronous
// on purpose: an asynchronous produce would return before the broker had the
// event, which would hide the failure this example is built to show.
func (p *Publisher) Publish(ctx context.Context, e order.OrderPlaced) error {
	payload, err := json.Marshal(e)
	if err != nil {
		return fmt.Errorf("marshal event %s: %w", e.EventID, err)
	}

	record := &kgo.Record{
		Topic: p.topic,
		Key:   []byte(e.PartitionKey()),
		Value: payload,
	}
	if err := p.client.ProduceSync(ctx, record).FirstErr(); err != nil {
		return fmt.Errorf("produce event %s to %s: %w", e.EventID, p.topic, err)
	}
	return nil
}
