package order_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/rahulndeo/patterns-in-practice/patterns/outbox/go/internal/order"
)

var placedAt = time.Date(2026, 3, 14, 9, 30, 0, 0, time.UTC)

func TestNewValidOrder(t *testing.T) {
	o, err := order.New("  11111111-1111-4111-8111-111111111111  ", " cust-ada ", " SKU-TENT-2P ", 2, placedAt)
	if err != nil {
		t.Fatalf("New() returned error: %v", err)
	}
	want := order.Order{
		ID:         "11111111-1111-4111-8111-111111111111",
		CustomerID: "cust-ada",
		SKU:        "SKU-TENT-2P",
		Quantity:   2,
		Status:     order.StatusPlaced,
		PlacedAt:   placedAt,
	}
	if o != want {
		t.Errorf("New() = %+v, want %+v", o, want)
	}
}

func TestNewNormalisesTimestampToUTC(t *testing.T) {
	denver := time.FixedZone("MDT", -6*60*60)
	local := placedAt.In(denver)

	o, err := order.New("order-1", "cust-ada", "SKU-TENT-2P", 1, local)
	if err != nil {
		t.Fatalf("New() returned error: %v", err)
	}
	if o.PlacedAt.Location() != time.UTC {
		t.Errorf("PlacedAt location = %v, want UTC", o.PlacedAt.Location())
	}
	if !o.PlacedAt.Equal(placedAt) {
		t.Errorf("PlacedAt = %v, want the same instant as %v", o.PlacedAt, placedAt)
	}
}

func TestNewRejectsInvalidOrders(t *testing.T) {
	cases := []struct {
		name       string
		id         string
		customerID string
		sku        string
		quantity   int
		want       error
	}{
		{"empty id", "", "cust-ada", "SKU-TENT-2P", 1, order.ErrMissingID},
		{"blank id", "   ", "cust-ada", "SKU-TENT-2P", 1, order.ErrMissingID},
		{"empty customer", "order-1", "", "SKU-TENT-2P", 1, order.ErrMissingCustomerID},
		{"blank customer", "order-1", "\t", "SKU-TENT-2P", 1, order.ErrMissingCustomerID},
		{"empty sku", "order-1", "cust-ada", "", 1, order.ErrMissingSKU},
		{"zero quantity", "order-1", "cust-ada", "SKU-TENT-2P", 0, order.ErrInvalidQuantity},
		{"negative quantity", "order-1", "cust-ada", "SKU-TENT-2P", -3, order.ErrInvalidQuantity},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := order.New(c.id, c.customerID, c.sku, c.quantity, placedAt)
			if !errors.Is(err, c.want) {
				t.Fatalf("New() error = %v, want %v", err, c.want)
			}
			if got != (order.Order{}) {
				t.Errorf("New() returned %+v on error, want the zero Order", got)
			}
		})
	}
}

func TestPlacedEventCopiesTheOrderFacts(t *testing.T) {
	o, err := order.New("order-1", "cust-ada", "SKU-TENT-2P", 2, placedAt)
	if err != nil {
		t.Fatalf("New() returned error: %v", err)
	}

	e := order.PlacedEvent("event-1", o)
	want := order.OrderPlaced{
		EventID:    "event-1",
		OrderID:    "order-1",
		CustomerID: "cust-ada",
		SKU:        "SKU-TENT-2P",
		Quantity:   2,
		OccurredAt: placedAt,
	}
	if e != want {
		t.Errorf("PlacedEvent() = %+v, want %+v", e, want)
	}
	if got := e.PartitionKey(); got != o.ID {
		t.Errorf("PartitionKey() = %q, want the order id %q", got, o.ID)
	}
}

// The event crosses a process boundary as JSON, so the wire names are part of
// the contract with consumers and should not drift silently.
func TestOrderPlacedWireFormat(t *testing.T) {
	e := order.OrderPlaced{
		EventID:    "event-1",
		OrderID:    "order-1",
		CustomerID: "cust-ada",
		SKU:        "SKU-TENT-2P",
		Quantity:   2,
		OccurredAt: placedAt,
	}

	raw, err := json.Marshal(e)
	if err != nil {
		t.Fatalf("Marshal() returned error: %v", err)
	}
	const want = `{"event_id":"event-1","order_id":"order-1","customer_id":"cust-ada","sku":"SKU-TENT-2P","quantity":2,"occurred_at":"2026-03-14T09:30:00Z"}`
	if string(raw) != want {
		t.Errorf("Marshal() =\n %s\nwant\n %s", raw, want)
	}

	var back order.OrderPlaced
	if err := json.Unmarshal(raw, &back); err != nil {
		t.Fatalf("Unmarshal() returned error: %v", err)
	}
	if !back.OccurredAt.Equal(e.OccurredAt) {
		t.Errorf("round trip OccurredAt = %v, want %v", back.OccurredAt, e.OccurredAt)
	}
}
