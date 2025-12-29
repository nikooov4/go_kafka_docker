package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"

	"kafkalab/internal/config"
	"kafkalab/internal/kafkautil"
	"kafkalab/internal/model"
)

func main() {
	cfg := config.Load("warehouse")
	groupID := env("GROUP_ID", "warehouse")
	warehouseID := env("WAREHOUSE_ID", "msk-1")

	log.Printf("[warehouse] starting; group=%s wh=%s brokers=%v ordersTopic=%s",
		groupID, warehouseID, cfg.Brokers, cfg.OrdersTopic)

	reader := kafkautil.NewGroupReader(cfg.Brokers, groupID, cfg.OrdersTopic)
	defer reader.Close()

	shipWriter := kafkautil.NewWriter(cfg.Brokers, cfg.ShipmentsTopic)
	defer shipWriter.Close()

	dlqWriter := kafkautil.NewWriter(cfg.Brokers, cfg.DLQTopic)
	defer dlqWriter.Close()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("[warehouse] shutdown")
			return
		default:
		}

		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[warehouse] fetch error: %v", err)
			continue
		}

		if err := processOrder(ctx, cfg.ServiceName, warehouseID, shipWriter, dlqWriter, rng, msg); err != nil {
			log.Printf("[warehouse] process error (DLQ+commit): %v", err)
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("[warehouse] commit error: %v", err)
		}
	}
}

func processOrder(
	ctx context.Context,
	consumer string,
	warehouseID string,
	shipWriter *kafka.Writer,
	dlqWriter *kafka.Writer,
	rng *rand.Rand,
	msg kafka.Message,
) error {
	var event model.OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return sendToDLQ(ctx, dlqWriter, consumer, msg, fmt.Errorf("unmarshal order: %w", err))
	}
	if event.Type != "OrderCreated" {
		log.Printf("[warehouse] ignore type=%s orderId=%s", event.Type, event.OrderID)
		return nil
	}

	// Симуляция склада
	time.Sleep(time.Duration(100+rng.Intn(300)) * time.Millisecond)
	if rng.Float64() < 0.1 {
		return sendToDLQ(ctx, dlqWriter, consumer, msg, fmt.Errorf("out of stock for order %s", event.OrderID))
	}

	ship := model.ShipmentEvent{
		EventID:   uuid.NewString(),
		Type:      "ShipmentCreated",
		OrderID:   event.OrderID,
		Warehouse: warehouseID,
		CreatedAt: time.Now().UTC(),
	}
	b, err := json.Marshal(ship)
	if err != nil {
		return sendToDLQ(ctx, dlqWriter, consumer, msg, fmt.Errorf("marshal shipment: %w", err))
	}

	out := kafka.Message{
		Key:   []byte(event.OrderID),
		Value: b,
		Time:  time.Now(),
		Headers: []kafka.Header{{Key: "eventType", Value: []byte(ship.Type)}},
	}
	if err := shipWriter.WriteMessages(ctx, out); err != nil {
		return sendToDLQ(ctx, dlqWriter, consumer, msg, fmt.Errorf("produce shipment: %w", err))
	}

	log.Printf("[warehouse] shipped orderId=%s warehouse=%s (partition=%d offset=%d)", event.OrderID, warehouseID, msg.Partition, msg.Offset)
	return nil
}

func sendToDLQ(ctx context.Context, dlqWriter *kafka.Writer, consumer string, msg kafka.Message, cause error) error {
	dlq := model.DLQMessage{
		FailedAt:  time.Now().UTC(),
		Consumer:  consumer,
		Error:     cause.Error(),
		Topic:     msg.Topic,
		Partition: msg.Partition,
		Offset:    msg.Offset,
		Key:       string(msg.Key),
		Value:     string(msg.Value),
	}
	b, _ := json.Marshal(dlq)
	_ = dlqWriter.WriteMessages(ctx, kafka.Message{
		Key:   msg.Key,
		Value: b,
		Time:  time.Now(),
		Headers: []kafka.Header{{Key: "dlqConsumer", Value: []byte(consumer)}},
	})
	return cause
}

func env(key, def string) string {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	return v
}
