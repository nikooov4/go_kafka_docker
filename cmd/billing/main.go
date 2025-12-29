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
	cfg := config.Load("billing")
	groupID := env("GROUP_ID", "billing")
	log.Printf("[billing] starting; group=%s brokers=%v ordersTopic=%s", groupID, cfg.Brokers, cfg.OrdersTopic)

	reader := kafkautil.NewGroupReader(cfg.Brokers, groupID, cfg.OrdersTopic)
	defer reader.Close()

	paymentsWriter := kafkautil.NewWriter(cfg.Brokers, cfg.PaymentsTopic)
	defer paymentsWriter.Close()

	dlqWriter := kafkautil.NewWriter(cfg.Brokers, cfg.DLQTopic)
	defer dlqWriter.Close()

	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("[billing] shutdown")
			return
		default:
		}

		msg, err := reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("[billing] fetch error: %v", err)
			continue
		}

		if err := processOrder(ctx, cfg, paymentsWriter, dlqWriter, rng, msg); err != nil {
			log.Printf("[billing] process error (DLQ+commit): %v", err)
		}

		if err := reader.CommitMessages(ctx, msg); err != nil {
			log.Printf("[billing] commit error: %v", err)
		}
	}
}

func processOrder(
	ctx context.Context,
	cfg config.Config,
	paymentsWriter *kafka.Writer,
	dlqWriter *kafka.Writer,
	rng *rand.Rand,
	msg kafka.Message,
) error {
	var event model.OrderEvent
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return sendToDLQ(ctx, dlqWriter, cfg.ServiceName, msg, fmt.Errorf("unmarshal order: %w", err))
	}
	if event.Type != "OrderCreated" {
		log.Printf("[billing] ignore type=%s orderId=%s", event.Type, event.OrderID)
		return nil
	}

	amount := 0
	for _, it := range event.Items {
		if it.Qty <= 0 || it.PriceCents <= 0 {
			return sendToDLQ(ctx, dlqWriter, cfg.ServiceName, msg, fmt.Errorf("invalid item in order %s", event.OrderID))
		}
		amount += it.Qty * it.PriceCents
	}
	if amount <= 0 {
		return sendToDLQ(ctx, dlqWriter, cfg.ServiceName, msg, fmt.Errorf("amount <= 0 for order %s", event.OrderID))
	}

	// Симуляция внешнего платежного провайдера
	time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
	if rng.Float64() < 0.2 {
		return sendToDLQ(ctx, dlqWriter, cfg.ServiceName, msg, fmt.Errorf("payment provider временно недоступен"))
	}

	pay := model.PaymentEvent{
		EventID:     uuid.NewString(),
		Type:        "PaymentProcessed",
		OrderID:     event.OrderID,
		AmountCents: amount,
		PaidAt:      time.Now().UTC(),
	}
	b, err := json.Marshal(pay)
	if err != nil {
		return sendToDLQ(ctx, dlqWriter, cfg.ServiceName, msg, fmt.Errorf("marshal payment: %w", err))
	}

	out := kafka.Message{
		Key:   []byte(event.OrderID),
		Value: b,
		Time:  time.Now(),
		Headers: []kafka.Header{{Key: "eventType", Value: []byte(pay.Type)}},
	}
	if err := paymentsWriter.WriteMessages(ctx, out); err != nil {
		return sendToDLQ(ctx, dlqWriter, cfg.ServiceName, msg, fmt.Errorf("produce payment: %w", err))
	}

	log.Printf("[billing] paid orderId=%s amount=%d (partition=%d offset=%d)", event.OrderID, amount, msg.Partition, msg.Offset)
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
