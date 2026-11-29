package experiment

import (
	"math"
	"slices"
	"time"
)

// Commit is an order the database holds, and when its transaction returned.
// A zero At means the commit time is unknown; the order still counts towards
// lost, but contributes no delay sample.
type Commit struct {
	OrderID string
	At      time.Time
}

// Delivery is one record the consumer received, and when.
type Delivery struct {
	EventID string
	OrderID string
	At      time.Time
}

// Report is what Reconcile found.
type Report struct {
	Committed  int // orders in the database
	Deliveries int // records consumed, duplicates included
	// Lost counts committed orders no delivery mentions.
	Lost int
	// Ghost counts distinct events about an order that was never committed.
	// Redeliveries of a ghost event count towards Duplicate, not here.
	Ghost int
	// Duplicate counts extra deliveries: an event received three times adds
	// two.
	Duplicate int
	// Delays holds one commit-to-consume sample per committed order that was
	// delivered, measured to its first delivery. A negative sample means the
	// event arrived before the order committed, which send-then-save allows.
	Delays []time.Duration
}

// Reconcile matches deliveries to commits by order id, and deduplicates
// deliveries by event id, the way an idempotent consumer would.
func Reconcile(commits []Commit, deliveries []Delivery) Report {
	r := Report{Committed: len(commits), Deliveries: len(deliveries)}

	committed := make(map[string]time.Time, len(commits))
	for _, c := range commits {
		committed[c.OrderID] = c.At
	}

	firstSeen := make(map[string]time.Time) // order id -> first delivery
	seenEvent := make(map[string]bool)
	for _, d := range deliveries {
		if seenEvent[d.EventID] {
			r.Duplicate++
			continue
		}
		seenEvent[d.EventID] = true
		if _, ok := committed[d.OrderID]; !ok {
			r.Ghost++
			continue
		}
		if t, ok := firstSeen[d.OrderID]; !ok || d.At.Before(t) {
			firstSeen[d.OrderID] = d.At
		}
	}

	for _, c := range commits {
		got, ok := firstSeen[c.OrderID]
		if !ok {
			r.Lost++
			continue
		}
		if !c.At.IsZero() {
			r.Delays = append(r.Delays, got.Sub(c.At))
		}
	}
	return r
}

// Percentile returns the p-th percentile of samples by the nearest-rank
// method: the smallest sample with at least p percent of samples at or below
// it. p is clamped to [0, 100]; p of 0 returns the minimum. It returns false
// when there are no samples. samples is not modified.
func Percentile(samples []time.Duration, p float64) (time.Duration, bool) {
	if len(samples) == 0 || math.IsNaN(p) {
		return 0, false
	}
	sorted := slices.Clone(samples)
	slices.Sort(sorted)
	p = min(max(p, 0), 100)
	// Multiply before dividing: p/100 first would turn 99 into 0.98999...,
	// and a rank that should be exact into one that rounds the wrong way.
	rank := int(math.Ceil(p * float64(len(sorted)) / 100))
	rank = min(max(rank, 1), len(sorted))
	return sorted[rank-1], true
}
