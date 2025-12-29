package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"os/signal"
	"syscall"

	"kafkalab/internal/config"
	"kafkalab/internal/kafkautil"
	"kafkalab/internal/model"
)

func main() {
	cfg := config.Load("audit")
	groupID := env("GROUP_ID", "audit")
	log.Printf("[audit] starting; group=%s brokers=%v topic=%s", groupID, cfg.Brokers, cfg.OrdersTopic)

	reader := kafkautil.NewGroupReader(cfg.Brokers, groupID, cfg.OrdersTopic)
	defer reader.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	for {
		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				log.Printf("[audit] shutdown")
				return
			}
			log.Printf("[audit] fetch error: %v", err)
			continue
		}

		var event model.OrderEvent
		if err := json.Unmarshal(msg.Value, &event); err != nil {
			log.Printf("[audit] bad json at offset=%d: %v", msg.Offset, err)
		} else {
			log.Printf("[audit] seen type=%s orderId=%s customerId=%s partition=%d offset=%d",
				event.Type, event.OrderID, event.CustomerID, msg.Partition, msg.Offset)
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("[audit] commit error: %v", err)
		}
	}
}

func env(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}
