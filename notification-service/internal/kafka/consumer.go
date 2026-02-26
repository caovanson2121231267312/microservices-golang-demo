package kafka

import (
	"context"
	"encoding/json"
	"log"

	"github.com/segmentio/kafka-go"
)

type Consumer struct {
	reader *kafka.Reader
}

func NewConsumer(brokers string) (*Consumer, error) {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: []string{brokers},
		Topic:   "notification.events",
		GroupID: "notification-service",
	})

	return &Consumer{reader: reader}, nil
}

func (c *Consumer) Read(ctx context.Context) (map[string]interface{}, error) {
	msg, err := c.reader.ReadMessage(ctx)
	if err != nil {
		return nil, err
	}

	var event map[string]interface{}
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		log.Printf("Error unmarshaling message: %v", err)
		return nil, err
	}

	return event, nil
}

func (c *Consumer) Close() error {
	return c.reader.Close()
}
