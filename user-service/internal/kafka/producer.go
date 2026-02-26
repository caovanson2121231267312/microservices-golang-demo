package kafka

import (
	"context"
	"encoding/json"
	"log"

	"github.com/segmentio/kafka-go"
)

type Producer struct {
	writer *kafka.Writer
}

type UserEvent struct {
	EventType string      `json:"event_type"`
	UserID   int         `json:"user_id"`
	Email    string      `json:"email"`
	Data     interface{} `json:"data"`
}

func NewProducer(brokers string) (*Producer, error) {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers),
		Topic:    "user.events",
		Balancer: &kafka.LeastBytes{},
		Async:    false,
	}

	return &Producer{writer: writer}, nil
}

func (p *Producer) PublishUserCreated(event UserEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.UserID))),
		Value: data,
	}

	log.Printf("Publishing user created event for user %d", event.UserID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) PublishUserUpdated(event UserEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.UserID))),
		Value: data,
	}

	log.Printf("Publishing user updated event for user %d", event.UserID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
