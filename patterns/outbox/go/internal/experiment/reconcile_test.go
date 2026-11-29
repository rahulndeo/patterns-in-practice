package experiment

import (
	"math"
	"reflect"
	"slices"
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

func at(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }

func TestReconcile(t *testing.T) {
	tests := []struct {
		name       string
		commits    []Commit
		deliveries []Delivery
		want       Report
	}{
		{
			name: "nothing at all",
			want: Report{},
		},
		{
			name:       "every order delivered once",
			commits:    []Commit{{"o1", at(0)}, {"o2", at(10)}},
			deliveries: []Delivery{{"e1", "o1", at(5)}, {"e2", "o2", at(30)}},
			want:       Report{Committed: 2, Deliveries: 2, Delays: []time.Duration{5 * time.Millisecond, 20 * time.Millisecond}},
		},
		{
			name:       "committed, never delivered, is lost",
			commits:    []Commit{{"o1", at(0)}, {"o2", at(0)}, {"o3", at(0)}},
			deliveries: []Delivery{{"e2", "o2", at(4)}},
			want:       Report{Committed: 3, Deliveries: 1, Lost: 2, Delays: []time.Duration{4 * time.Millisecond}},
		},
		{
			name:       "delivered, never committed, is a ghost",
			commits:    []Commit{{"o1", at(0)}},
			deliveries: []Delivery{{"e1", "o1", at(1)}, {"e9", "o9", at(2)}, {"e8", "o8", at(3)}},
			want:       Report{Committed: 1, Deliveries: 3, Ghost: 2, Delays: []time.Duration{time.Millisecond}},
		},
		{
			name:    "duplicates count extra deliveries and delay uses the first",
			commits: []Commit{{"o1", at(0)}, {"o2", at(0)}},
			deliveries: []Delivery{
				{"e1", "o1", at(7)}, {"e1", "o1", at(9)}, {"e1", "o1", at(12)},
				{"e2", "o2", at(8)}, {"e2", "o2", at(20)},
			},
			want: Report{Committed: 2, Deliveries: 5, Duplicate: 3, Delays: []time.Duration{7 * time.Millisecond, 8 * time.Millisecond}},
		},
		{
			name:       "a duplicated ghost is one ghost and one duplicate",
			deliveries: []Delivery{{"e9", "o9", at(1)}, {"e9", "o9", at(2)}},
			want:       Report{Deliveries: 2, Ghost: 1, Duplicate: 1},
		},
		{
			name:       "an event before its commit gives a negative delay",
			commits:    []Commit{{"o1", at(10)}},
			deliveries: []Delivery{{"e1", "o1", at(4)}},
			want:       Report{Committed: 1, Deliveries: 1, Delays: []time.Duration{-6 * time.Millisecond}},
		},
		{
			name:       "an unknown commit time counts but adds no delay",
			commits:    []Commit{{"o1", time.Time{}}, {"o2", time.Time{}}},
			deliveries: []Delivery{{"e1", "o1", at(4)}},
			want:       Report{Committed: 2, Deliveries: 1, Lost: 1},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := Reconcile(tt.commits, tt.deliveries)
			gotDelays, wantDelays := got.Delays, tt.want.Delays
			got.Delays, tt.want.Delays = nil, nil
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("Reconcile() counts = %+v, want %+v", got, tt.want)
			}
			slices.Sort(gotDelays)
			slices.Sort(wantDelays)
			if !slices.Equal(gotDelays, wantDelays) {
				t.Errorf("Reconcile() delays = %v, want %v", gotDelays, wantDelays)
			}
		})
	}
}

func durations(ms ...int) []time.Duration {
	out := make([]time.Duration, len(ms))
	for i, m := range ms {
		out[i] = time.Duration(m) * time.Millisecond
	}
	return out
}

func TestPercentile(t *testing.T) {
	hundred := make([]int, 100)
	for i := range hundred {
		hundred[i] = 100 - i // 100..1, reversed to prove it sorts
	}
	tests := []struct {
		name    string
		samples []time.Duration
		p       float64
		want    time.Duration
		ok      bool
	}{
		{"no samples", nil, 50, 0, false},
		{"NaN percentile", durations(1, 2), math.NaN(), 0, false},
		{"one sample p50", durations(7), 50, 7 * time.Millisecond, true},
		{"one sample p99", durations(7), 99, 7 * time.Millisecond, true},
		{"two samples p50 is the lower", durations(10, 20), 50, 10 * time.Millisecond, true},
		{"two samples p51 is the upper", durations(10, 20), 51, 20 * time.Millisecond, true},
		{"odd count p50 is the median", durations(5, 1, 3), 50, 3 * time.Millisecond, true},
		{"1..100 p50", durations(hundred...), 50, 50 * time.Millisecond, true},
		{"1..100 p99 is exact, not off by one", durations(hundred...), 99, 99 * time.Millisecond, true},
		{"1..100 p100 is the max", durations(hundred...), 100, 100 * time.Millisecond, true},
		{"p0 is the min", durations(4, 2, 9), 0, 2 * time.Millisecond, true},
		{"p above 100 clamps to the max", durations(4, 2, 9), 150, 9 * time.Millisecond, true},
		{"p below 0 clamps to the min", durations(4, 2, 9), -5, 2 * time.Millisecond, true},
		{"negative samples sort below zero", durations(-6, 3, 0), 1, -6 * time.Millisecond, true},
		{"p99 of ten is the max", durations(1, 2, 3, 4, 5, 6, 7, 8, 9, 10), 99, 10 * time.Millisecond, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := slices.Clone(tt.samples)
			got, ok := Percentile(tt.samples, tt.p)
			if got != tt.want || ok != tt.ok {
				t.Errorf("Percentile(%v, %v) = %v, %v; want %v, %v", tt.samples, tt.p, got, ok, tt.want, tt.ok)
			}
			if !slices.Equal(before, tt.samples) {
				t.Errorf("Percentile modified its input: %v became %v", before, tt.samples)
			}
		})
	}
}
