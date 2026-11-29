package experiment

import "fmt"

// Mode is one way of getting an order and its event out.
type Mode string

// The modes the experiment compares.
const (
	// SaveThenSend is naive.Service: commit the order, then publish.
	SaveThenSend Mode = "save-then-send"
	// SendThenSave publishes first and commits second:
	// naive.SendThenSaveService.
	SendThenSave Mode = "send-then-save"
	// NaiveHang is SaveThenSend with a broker that sometimes hangs inside the
	// publish, after the order has committed, instead of a process that dies
	// before it.
	NaiveHang Mode = "naive-hang"
	// Outbox is outbox.Service plus outbox.Relay.
	Outbox Mode = "outbox"
	// OutboxHang is Outbox with a broker that sometimes hangs mid-publish
	// instead of a relay that crashes.
	OutboxHang Mode = "outbox-hang"
)

// Modes lists every mode, in the order the docs describe them.
var Modes = []Mode{SaveThenSend, SendThenSave, NaiveHang, Outbox, OutboxHang}

// ParseMode returns the Mode named s.
func ParseMode(s string) (Mode, error) {
	for _, m := range Modes {
		if string(m) == s {
			return m, nil
		}
	}
	return "", fmt.Errorf("unknown mode %q; want one of %v", s, Modes)
}

// Point is where the experiment fails this mode: the point between its two
// writes, where one has happened and the other has not.
func (m Mode) Point() Point {
	switch m {
	case SaveThenSend:
		return BeforePublish
	case SendThenSave:
		return BeforeCommit
	case Outbox:
		return AfterPublish
	case NaiveHang, OutboxHang:
		return DuringPublish
	default:
		return 0
	}
}

// HasRelay reports whether the mode writes through the outbox and so runs
// relays.
func (m Mode) HasRelay() bool { return m == Outbox || m == OutboxHang }

// Hangs reports whether the mode's injected failure is a broker hang.
func (m Mode) Hangs() bool { return m == NaiveHang || m == OutboxHang }
