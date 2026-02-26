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

type ProductEvent struct {
	EventType  string      `json:"event_type"`
	ProductID int         `json:"product_id"`
	Data      interface{} `json:"data"`
}

func NewProducer(brokers string) (*Producer, error) {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers),
		Topic:    "product.events",
		Balancer: &kafka.LeastBytes{},
		Async:    false,
	}

	return &Producer{writer: writer}, nil
}

func (p *Producer) PublishProductCreated(event ProductEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.ProductID))),
		Value: data,
	}

	log.Printf("Publishing product created event for product %d", event.ProductID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) PublishProductUpdated(event ProductEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.ProductID))),
		Value: data,
	}

	log.Printf("Publishing product updated event for product %d", event.ProductID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) PublishOutOfStock(event ProductEvent) error {
	data, err := json.Marshal(event)
	if err != nil {
		return err
	}

	msg := kafka.Message{
		Key:   []byte(string(rune(event.ProductID))),
		Value: data,
	}

	log.Printf("Publishing out of stock event for product %d", event.ProductID)
	return p.writer.WriteMessages(context.Background(), msg)
}

func (p *Producer) Close() error {
	return p.writer.Close()
}
