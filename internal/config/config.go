package config

import (
	"os"
	"strings"
)

type Config struct {
	Brokers        []string
	OrdersTopic    string
	PaymentsTopic  string
	ShipmentsTopic string
	DLQTopic       string
	HTTPPort       string
	ServiceName    string
}

func Load(serviceName string) Config {
	return Config{
		Brokers:        splitCSV(env("KAFKA_BROKERS", "localhost:9092")),
		OrdersTopic:    env("ORDERS_TOPIC", "orders"),
		PaymentsTopic:  env("PAYMENTS_TOPIC", "payments"),
		ShipmentsTopic: env("SHIPMENTS_TOPIC", "shipments"),
		DLQTopic:       env("DLQ_TOPIC", "orders.dlq"),
		HTTPPort:       env("HTTP_PORT", "8080"),
		ServiceName:    serviceName,
	}
}

func env(key, def string) string {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return def
	}
	return v
}

func splitCSV(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}
