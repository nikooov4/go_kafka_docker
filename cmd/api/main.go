package main

import (
	"context"
	"encoding/json"
	"fmt"
	"kafkalab/internal/config"
	"kafkalab/internal/kafkautil"
	"kafkalab/internal/model"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
)

func main() {
	cfg := config.Load("api")
	log.Printf("[api] starting; brokers=%v ordersTopic=%s", cfg.Brokers, cfg.OrdersTopic)

	// Создание Producer
	writer := kafkautil.NewWriter(cfg.Brokers, cfg.OrdersTopic)
	defer writer.Close()

	h := &handler{cfg: cfg, writer: writer}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("API is running. Endpoints: GET /health, POST /orders\n"))
	})

	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/orders", h.createOrder)

	srv := &http.Server{
		Addr:              ":" + cfg.HTTPPort,
		Handler:           logMiddleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("[api] HTTP listen on :%s", cfg.HTTPPort)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("[api] ListenAndServe: %v", err)
		}
	}()

	<-ctx.Done()
	log.Printf("[api] shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
}

type handler struct {
	cfg    config.Config
	writer *kafka.Writer
}

func (h *handler) createOrder(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	defer r.Body.Close()

	var req model.OrderRequest
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(&req); err != nil {
		http.Error(w, "bad json: "+err.Error(), http.StatusBadRequest)
		return
	}
	if err := validateOrderRequest(req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	orderID := uuid.NewString()
	eventID := uuid.NewString()

	event := model.OrderEvent{
		EventID:    eventID,
		Type:       "OrderCreated",
		OrderID:    orderID,
		CustomerID: req.CustomerID,
		Items:      req.Items,
		CreatedAt:  time.Now().UTC(),
	}

	payload, err := json.Marshal(event)
	if err != nil {
		http.Error(w, "marshal: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// KEY = orderID → все события одного заказа попадут в одну partition (важно для порядка)
	msg := kafka.Message{
		Key:     []byte(orderID),
		Value:   payload,
		Time:    time.Now(),
		Headers: []kafka.Header{{Key: "eventType", Value: []byte(event.Type)}},
	}

	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := h.writer.WriteMessages(ctx, msg); err != nil {
		http.Error(w, "kafka write: "+err.Error(), http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"orderId": orderID,
		"eventId": eventID,
		"topic":   h.cfg.OrdersTopic,
	})
}

func validateOrderRequest(req model.OrderRequest) error {
	if req.CustomerID == "" {
		return fmt.Errorf("customerId is required")
	}
	if len(req.Items) == 0 {
		return fmt.Errorf("items must not be empty")
	}
	for i, it := range req.Items {
		if it.SKU == "" {
			return fmt.Errorf("items[%d].sku is required", i)
		}
		if it.Qty <= 0 {
			return fmt.Errorf("items[%d].qty must be > 0", i)
		}
		if it.PriceCents <= 0 {
			return fmt.Errorf("items[%d].priceCents must be > 0", i)
		}
	}
	return nil
}

func logMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		next.ServeHTTP(w, r)
		log.Printf("[api] %s %s in %s", r.Method, r.URL.Path, time.Since(start).Truncate(time.Millisecond))
	})
}
