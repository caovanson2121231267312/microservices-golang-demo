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

type OrderEvent struct {
	EventType string      `json:"event_type"`
	OrderID  int         `json:"order_id"`
	UserID   int         `json:"user_id"`
	Data     interface{} `json:"data"`
}

func NewProducer(brokers string) (*Producer, error) {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers),
		Topic:    "order.events",
		Balancer: &kafka.LeastBytes{},
		Async:    false,
	}

	return &Producer{writer: writer}, nil
}

func (p *Producer) PublishOrderCreated(event OrderEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.OrderID))),
		Value: data,
	}

	log.Printf("Publishing order created event for order %d", event.OrderID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) PublishOrderUpdated(event OrderEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.OrderID))),
		Value: data,
	}

	log.Printf("Publishing order updated event for order %d", event.OrderID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) PublishOrderCancelled(event OrderEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.OrderID))),
		Value: data,
	}

	log.Printf("Publishing order cancelled event for order %d", event.OrderID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
