package kafkautil

import (
	"time"

	"github.com/segmentio/kafka-go"
)

func NewWriter(brokers []string, topic string) *kafka.Writer {
	return &kafka.Writer{
		Addr:                   kafka.TCP(brokers...), // куда подключаемся
		Topic:                  topic,                 // куда пишем
		Balancer:               &kafka.Hash{},         // партиционирование по key
		RequiredAcks:           kafka.RequireAll,      // ждем подтверждение от брокера
		AllowAutoTopicCreation: false,
		BatchTimeout:           50 * time.Millisecond,
	}
}

func NewGroupReader(brokers []string, groupID, topic string) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers:                brokers,
		GroupID:                groupID,
		Topic:                  topic,
		MinBytes:               1e3,
		MaxBytes:               10e6,
		MaxWait:                500 * time.Millisecond,
		CommitInterval:         0, // коммит вручную (Fetch -> process -> Commit)
		RebalanceTimeout:       30 * time.Second,
		HeartbeatInterval:      3 * time.Second,
		SessionTimeout:         30 * time.Second,
		StartOffset:            kafka.FirstOffset,
		WatchPartitionChanges:  true,
		PartitionWatchInterval: 5 * time.Second,
	})
}
