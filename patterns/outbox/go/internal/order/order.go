// Package order is the retail ordering domain the outbox examples are built on:
// an Order a customer places, and the OrderPlaced event that downstream
// fulfilment, invoicing and notification services react to.
package order

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// StatusPlaced is the only status increment 1 writes. The rest of the order
// lifecycle is out of scope: these examples are about getting one event out of
// one transaction, not about modelling fulfilment.
const StatusPlaced = "placed"

// Validation errors returned by New.
var (
	ErrMissingID         = errors.New("order id is required")
	ErrMissingCustomerID = errors.New("customer id is required")
	ErrMissingSKU        = errors.New("sku is required")
	ErrInvalidQuantity   = errors.New("quantity must be positive")
)

// Order is one customer order, shaped like the row in the orders table.
type Order struct {
	ID         string
	CustomerID string
	SKU        string
	Quantity   int
	Status     string
	PlacedAt   time.Time
}

// New trims and validates the parts of an order and returns it ready to store.
// The caller supplies the id and the timestamp so that both are injectable in
// tests and so that nothing in this package reaches for the wall clock.
func New(id, customerID, sku string, quantity int, placedAt time.Time) (Order, error) {
	o := Order{
		ID:         strings.TrimSpace(id),
		CustomerID: strings.TrimSpace(customerID),
		SKU:        strings.TrimSpace(sku),
		Quantity:   quantity,
		Status:     StatusPlaced,
		PlacedAt:   placedAt.UTC(),
	}
	switch {
	case o.ID == "":
		return Order{}, ErrMissingID
	case o.CustomerID == "":
		return Order{}, ErrMissingCustomerID
	case o.SKU == "":
		return Order{}, ErrMissingSKU
	case o.Quantity <= 0:
		return Order{}, fmt.Errorf("%w, got %d", ErrInvalidQuantity, o.Quantity)
	}
	return o, nil
}

// OrderPlaced announces that an order was accepted. It carries the fields a
// consumer needs to act, so that reacting to the event does not require a read
// back into the orders table.
type OrderPlaced struct {
	EventID    string    `json:"event_id"`
	OrderID    string    `json:"order_id"`
	CustomerID string    `json:"customer_id"`
	SKU        string    `json:"sku"`
	Quantity   int       `json:"quantity"`
	OccurredAt time.Time `json:"occurred_at"`
}

// PlacedEvent builds the event announcing o. OccurredAt is the order's own
// PlacedAt, not the time the event was built: the fact happened when the order
// was placed, however much later it reaches the broker.
func PlacedEvent(eventID string, o Order) OrderPlaced {
	return OrderPlaced{
		EventID:    eventID,
		OrderID:    o.ID,
		CustomerID: o.CustomerID,
		SKU:        o.SKU,
		Quantity:   o.Quantity,
		OccurredAt: o.PlacedAt,
	}
}

// PartitionKey keeps every event about one order on the same partition, so a
// consumer sees them in the order they happened.
func (e OrderPlaced) PartitionKey() string { return e.OrderID }
