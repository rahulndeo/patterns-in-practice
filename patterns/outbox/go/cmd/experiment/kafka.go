package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/experiment"
	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// createTopic creates the run's topic with one partition before anything
// produces to it. Relying on auto-creation would leave the consumer to find
// the topic on a later metadata refresh, and the first events would measure
// that refresh instead of the delivery path.
func createTopic(ctx context.Context, seeds []string, topic string) error {
	cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		return fmt.Errorf("create admin client: %w", err)
	}
	defer cl.Close()

	t := kmsg.NewCreateTopicsRequestTopic()
	t.Topic = topic
	t.NumPartitions = 1
	t.ReplicationFactor = -1 // the broker's default
	req := kmsg.NewPtrCreateTopicsRequest()
	req.Topics = []kmsg.CreateTopicsRequestTopic{t}
	req.TimeoutMillis = 10_000

	resp, err := req.RequestWith(ctx, cl)
	if err != nil {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	if len(resp.Topics) != 1 {
		return fmt.Errorf("create topic %s: broker answered for %d topics", topic, len(resp.Topics))
	}
	if err := kerr.ErrorForCode(resp.Topics[0].ErrorCode); err != nil {
		return fmt.Errorf("create topic %s: %w", topic, err)
	}
	return nil
}

// deleteTopic removes the run's topic. A failure is reported, not returned:
// the results are already written by then.
func deleteTopic(seeds []string, topic string) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...))
	if err != nil {
		fmt.Fprintf(os.Stderr, "experiment: delete topic %s: %v\n", topic, err)
		return
	}
	defer cl.Close()

	t := kmsg.NewDeleteTopicsRequestTopic()
	t.Topic = &topic
	req := kmsg.NewPtrDeleteTopicsRequest()
	req.Topics = []kmsg.DeleteTopicsRequestTopic{t}
	req.TopicNames = []string{topic}
	req.TimeoutMillis = 10_000
	resp, err := req.RequestWith(ctx, cl)
	if err == nil && len(resp.Topics) == 1 {
		err = kerr.ErrorForCode(resp.Topics[0].ErrorCode)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "experiment: delete topic %s: %v\n", topic, err)
	}
}

// consumer reads the run's topic from the start and stamps each record with
// the time it was received. It implements experiment.Consumer.
type consumer struct {
	cl   *kgo.Client
	done chan struct{}

	mu         sync.Mutex
	deliveries []experiment.Delivery
	err        error
}

func startConsumer(ctx context.Context, seeds []string, topic string) (*consumer, error) {
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(seeds...),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		// Return a fetch as soon as a record is there rather than waiting to
		// fill a batch; the delay is what is being measured.
		kgo.FetchMinBytes(1),
		kgo.FetchMaxWait(100*time.Millisecond),
	)
	if err != nil {
		return nil, fmt.Errorf("create consumer: %w", err)
	}
	if err := cl.Ping(ctx); err != nil {
		cl.Close()
		return nil, fmt.Errorf("ping brokers for consumer: %w", err)
	}
	c := &consumer{cl: cl, done: make(chan struct{})}
	go c.poll()
	return c, nil
}

func (c *consumer) poll() {
	defer close(c.done)
	for {
		fetches := c.cl.PollFetches(context.Background())
		if fetches.IsClientClosed() {
			return
		}
		now := time.Now()
		var batch []experiment.Delivery
		// Fetch errors are reported and polling carries on: the client
		// retries them, and a record it never reads shows up as lost anyway.
		fetches.EachError(func(topic string, partition int32, err error) {
			fmt.Fprintf(os.Stderr, "experiment: consumer fetch %s/%d: %v\n", topic, partition, err)
		})
		var ferr error
		fetches.EachRecord(func(r *kgo.Record) {
			var e order.OrderPlaced
			if err := json.Unmarshal(r.Value, &e); err != nil {
				ferr = errors.Join(ferr, fmt.Errorf("decode record at offset %d: %w", r.Offset, err))
				return
			}
			batch = append(batch, experiment.Delivery{EventID: e.EventID, OrderID: e.OrderID, At: now})
		})
		c.mu.Lock()
		c.deliveries = append(c.deliveries, batch...)
		if ferr != nil && c.err == nil {
			c.err = ferr
		}
		c.mu.Unlock()
	}
}

// WaitFor implements experiment.Consumer. A record that does not decode ends
// the wait: it would otherwise be counted as lost, which it is not.
func (c *consumer) WaitFor(ctx context.Context, n int) ([]experiment.Delivery, error) {
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		c.mu.Lock()
		got, err := slices.Clone(c.deliveries), c.err
		c.mu.Unlock()
		switch {
		case err != nil:
			return got, err
		case len(got) >= n:
			return got, nil
		}
		select {
		case <-ctx.Done():
			return got, ctx.Err()
		case <-tick.C:
		}
	}
}

func (c *consumer) close() {
	c.cl.Close()
	<-c.done
}
