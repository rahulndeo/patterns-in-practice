// Package experiment fails each way of placing an order at its worst point, on
// purpose and at a chosen rate, then reconciles the orders that committed
// against the events a consumer actually received.
//
// Everything here runs against small interfaces, so the tests drive it with the
// in-memory store and a fake broker. cmd/experiment wires in Postgres and
// Redpanda.
package experiment

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
)

// Point is a place in the write path where a failure can be injected. Each
// hook in this package asks about its own Point, and an Injector fires only at
// the one it was built for, so one set of wrappers serves every mode.
type Point int

// The injection points. Which of them is "after commit" or "after publish"
// depends on the order a mode does its writes in; Mode.Point maps each mode to
// the point that is its worst.
const (
	// BeforePublish is just before an event is handed to the broker. In
	// save-then-send the order has already committed here, so a failure leaves
	// a committed order whose event never leaves the process: a lost event.
	BeforePublish Point = iota + 1
	// BeforeCommit is just before the order row is written. In send-then-save
	// the broker has already acknowledged the event here, so a failure leaves
	// an event about an order that does not exist: a ghost event.
	BeforeCommit
	// AfterPublish is just after the broker acknowledges an event the relay
	// sent, before the relay records that it did. A failure here kills the
	// relay mid-batch; its claim transaction rolls back, and the restarted
	// relay sends the whole batch again: duplicates.
	AfterPublish
	// DuringPublish is inside a relay publish, before the broker acks. A
	// failure here is a broker that hangs: the publish blocks for a while and
	// then succeeds, while the relay's claim transaction stays open.
	DuringPublish
)

func (p Point) String() string {
	switch p {
	case BeforePublish:
		return "before-publish"
	case BeforeCommit:
		return "before-commit"
	case AfterPublish:
		return "after-publish"
	case DuringPublish:
		return "during-publish"
	default:
		return fmt.Sprintf("Point(%d)", int(p))
	}
}

// ErrInjected is the failure an Injector causes. Wrappers that turn it into an
// error return it, so callers can tell an injected failure from a real one.
var ErrInjected = errors.New("failure injected by the experiment")

// Injector decides, each time the write path passes a Point, whether to fail
// there.
type Injector interface {
	Fail(at Point) bool
}

// SeededInjector fails at one Point with a fixed probability, drawing from a
// deterministic RNG. It is safe for concurrent use.
//
// A call at any other Point returns false without drawing, so how often the
// other hooks are passed has no effect on which calls at the chosen Point
// fail. Two injectors with the same seed, rate and point fail on the same
// calls, in the same order.
type SeededInjector struct {
	point Point
	rate  float64

	mu    sync.Mutex
	rng   *rand.Rand
	draws int
	fired int
}

// NewInjector returns an injector failing at point with probability rate on
// each call there. rate must be in [0, 1].
func NewInjector(point Point, rate float64, seed int64) (*SeededInjector, error) {
	if !(rate >= 0 && rate <= 1) { // also rejects NaN
		return nil, fmt.Errorf("fail rate must be between 0 and 1, got %v", rate)
	}
	switch point {
	case BeforePublish, BeforeCommit, AfterPublish, DuringPublish:
	default:
		return nil, fmt.Errorf("unknown injection point %v", point)
	}
	s := uint64(seed)
	return &SeededInjector{
		point: point,
		rate:  rate,
		rng:   rand.New(rand.NewPCG(s, s^0x9e3779b97f4a7c15)),
	}, nil
}

// Fail reports whether to fail at this call.
func (in *SeededInjector) Fail(at Point) bool {
	if at != in.point {
		return false
	}
	in.mu.Lock()
	defer in.mu.Unlock()
	in.draws++
	if in.rng.Float64() < in.rate {
		in.fired++
		return true
	}
	return false
}

// Draws returns how many calls were made at the injector's Point.
func (in *SeededInjector) Draws() int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.draws
}

// Fired returns how many of those calls failed.
func (in *SeededInjector) Fired() int {
	in.mu.Lock()
	defer in.mu.Unlock()
	return in.fired
}
