package model

import "time"

// То, что приходит по HTTP.
type OrderRequest struct {
	CustomerID string      `json:"customerId"`
	Items      []OrderItem `json:"items"`
}

type OrderItem struct {
	SKU        string `json:"sku"`
	Qty        int    `json:"qty"`
	PriceCents int    `json:"priceCents"`
}

// Событие в Kafka (topic orders)
type OrderEvent struct {
	EventID    string      `json:"eventId"`
	Type       string      `json:"type"` // OrderCreated
	OrderID    string      `json:"orderId"`
	CustomerID string      `json:"customerId"`
	Items      []OrderItem `json:"items"`
	CreatedAt  time.Time   `json:"createdAt"`
}

// Событие в Kafka (topic payments)
type PaymentEvent struct {
	EventID     string    `json:"eventId"`
	Type        string    `json:"type"` // PaymentProcessed
	OrderID     string    `json:"orderId"`
	AmountCents int       `json:"amountCents"`
	PaidAt      time.Time `json:"paidAt"`
}

// Событие в Kafka (topic shipments)
type ShipmentEvent struct {
	EventID   string    `json:"eventId"`
	Type      string    `json:"type"` // ShipmentCreated
	OrderID   string    `json:"orderId"`
	Warehouse string    `json:"warehouse"`
	CreatedAt time.Time `json:"createdAt"`
}

// DLQ (orders.dlq)
type DLQMessage struct {
	FailedAt  time.Time `json:"failedAt"`
	Consumer  string    `json:"consumer"`
	Error     string    `json:"error"`
	Topic     string    `json:"topic"`
	Partition int       `json:"partition"`
	Offset    int64     `json:"offset"`
	Key       string    `json:"key"`
	Value     string    `json:"value"`
}
