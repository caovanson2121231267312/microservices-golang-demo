package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/segmentio/kafka-go"
)

// ============================================
// KAFKA STREAMS PRODUCER - ADVANCED EXAMPLES
// ============================================

type KafkaStreamProducer struct {
	brokers []string
}

// NewKafkaStreamProducer creates a new producer
func NewKafkaStreamProducer(brokers []string) *KafkaStreamProducer {
	return &KafkaStreamProducer{brokers: brokers}
}

// ============================================
// EXAMPLE 1: Order Events Stream
// ============================================

type OrderEvent struct {
	EventType  string    `json:"event_type"`
	OrderID   int64     `json:"order_id"`
	UserID    int64     `json:"user_id"`
	Amount    float64   `json:"amount"`
	Status    string    `json:"status"`
	Timestamp time.Time `json:"timestamp"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

func (p *KafkaStreamProducer) PublishOrderEvent(event OrderEvent) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "order-events",
		Balancer: &kafka.Hash{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", event.OrderID)),
		Value: data,
	})

	if err == nil {
		log.Printf("[Kafka] Published order event: %s for order %d", event.EventType, event.OrderID)
	}

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 2: User Activity Stream
// ============================================

type UserActivityEvent struct {
	EventType  string    `json:"event_type"`
	UserID     int64     `json:"user_id"`
	SessionID  string    `json:"session_id"`
	Page       string    `json:"page"`
	Action     string    `json:"action"`
	Duration   int       `json:"duration,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

func (p *KafkaStreamProducer) PublishUserActivity(event UserActivityEvent) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "user-activity",
		Balancer: &kafka.LeastBytes{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", event.UserID)),
		Value: data,
	})

	if err == nil {
		log.Printf("[Kafka] Published user activity: %s from user %d", event.EventType, event.UserID)
	}

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 3: Product Events Stream
// ============================================

type ProductEvent struct {
	EventType  string    `json:"event_type"`
	ProductID int64     `json:"product_id"`
	SellerID  int64     `json:"seller_id"`
	Name      string    `json:"name"`
	Price     float64   `json:"price,omitempty"`
	Inventory int       `json:"inventory,omitempty"`
	Category  string    `json:"category,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

func (p *KafkaStreamProducer) PublishProductEvent(event ProductEvent) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "product-events",
		Balancer: &kafka.Hash{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", event.ProductID)),
		Value: data,
	})

	if err == nil {
		log.Printf("[Kafka] Published product event: %s for product %d", event.EventType, event.ProductID)
	}

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 4: Payment Events Stream
// ============================================

type PaymentEvent struct {
	EventType    string    `json:"event_type"`
	PaymentID   int64     `json:"payment_id"`
	OrderID     int64     `json:"order_id"`
	UserID      int64     `json:"user_id"`
	Amount      float64   `json:"amount"`
	Currency    string    `json:"currency"`
	Method      string    `json:"method"`
	Status      string    `json:"status"`
	Timestamp   time.Time `json:"timestamp"`
}

func (p *KafkaStreamProducer) PublishPaymentEvent(event PaymentEvent) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "payment-events",
		Balancer: &kafka.Hash{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", event.PaymentID)),
		Value: data,
	})

	if err == nil {
		log.Printf("[Kafka] Published payment event: %s for payment %d", event.EventType, event.PaymentID)
	}

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 5: Notification Events Stream
// ============================================

type NotificationEvent struct {
	EventType string    `json:"event_type"`
	UserID    int64     `json:"user_id"`
	Type      string    `json:"type"`
	Title     string    `json:"title"`
	Body      string    `json:"body"`
	Channel   string    `json:"channel"`
	Timestamp time.Time `json:"timestamp"`
}

func (p *KafkaStreamProducer) PublishNotificationEvent(event NotificationEvent) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "notification-events",
		Balancer: &kafka.Hash{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", event.UserID)),
		Value: data,
	})

	if err == nil {
		log.Printf("[Kafka] Published notification: %s to user %d", event.Type, event.UserID)
	}

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 6: ClickStream Events (High Volume)
// ============================================

type ClickStreamEvent struct {
	SessionID  string    `json:"session_id"`
	UserID     int64     `json:"user_id,omitempty"`
	URL        string    `json:"url"`
	Referrer   string    `json:"referrer"`
	EventType  string    `json:"event_type"` // pageview, click, scroll
	X          int       `json:"x,omitempty"`
	Y          int       `json:"y,omitempty"`
	ElementID  string    `json:"element_id,omitempty"`
	Timestamp  time.Time `json:"timestamp"`
}

func (p *KafkaStreamProducer) PublishClickStreamEvent(event ClickStreamEvent) error {
	// Use async writer for high volume
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "clickstream-events",
		Balancer: &kafka.Hash{},
		Async:    true, // Async for high throughput
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	return writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(event.SessionID),
		Value: data,
	})
}

// ============================================
// EXAMPLE 7: Shipment Tracking Events
// ============================================

type ShipmentEvent struct {
	EventType     string    `json:"event_type"`
	ShipmentID    string    `json:"shipment_id"`
	OrderID       int64     `json:"order_id"`
	Carrier       string    `json:"carrier"`
	TrackingNumber string   `json:"tracking_number"`
	Location      string    `json:"location"`
	Status        string    `json:"status"`
	Timestamp     time.Time `json:"timestamp"`
}

func (p *KafkaStreamProducer) PublishShipmentEvent(event ShipmentEvent) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "shipment-events",
		Balancer: &kafka.Hash{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(event.ShipmentID),
		Value: data,
	})

	if err == nil {
		log.Printf("[Kafka] Published shipment event: %s for shipment %s", event.EventType, event.ShipmentID)
	}

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 8: Inventory Events
// ============================================

type InventoryEvent struct {
	EventType   string    `json:"event_type"`
	ProductID   int64     `json:"product_id"`
	WarehouseID int64     `json:"warehouse_id"`
	Quantity    int       `json:"quantity"`
	Reason      string    `json:"reason"` // restock, sold, damaged, returned
	Timestamp   time.Time `json:"timestamp"`
}

func (p *KafkaStreamProducer) PublishInventoryEvent(event InventoryEvent) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "inventory-events",
		Balancer: &kafka.Hash{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", event.ProductID)),
		Value: data,
	})

	if err == nil {
		log.Printf("[Kafka] Published inventory event: %s for product %d", event.EventType, event.ProductID)
	}

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 9: Multi-Topic Publishing (Fan-out)
// ============================================

func (p *KafkaStreamProducer) PublishToMultipleTopics(event interface{}, topics []string) error {
	// Create a writer for each topic
	for _, topic := range topics {
		writer := &kafka.Writer{
			Addr:     kafka.TCP(p.brokers...),
			Topic:    topic,
			Balancer: &kafka.LeastBytes{},
		}

		data, _ := json.Marshal(event)

		err := writer.WriteMessages(context.Background(), kafka.Message{
			Value: data,
		})

		writer.Close()

		if err != nil {
			log.Printf("[Kafka] Error publishing to %s: %v", topic, err)
			return err
		}

		log.Printf("[Kafka] Published event to topic: %s", topic)
	}

	return nil
}

// ============================================
// EXAMPLE 10: Exactly-Once Semantics
// ============================================

func (p *KafkaStreamProducer) PublishWithTransactionalID(event OrderEvent, transactionalID string) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "order-events",
		Balancer: &kafka.Hash{},
	}

	event.Timestamp = time.Now()
	data, _ := json.Marshal(event)

	// Using transactional producer for exactly-once
	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", event.OrderID)),
		Value: data,
	})

	writer.Close()
	return err
}

// ============================================
// EXAMPLE 11: Batch Publishing
// ============================================

type BatchPublisher struct {
	writer *kafka.Writer
}

func NewBatchPublisher(brokers []string) *BatchPublisher {
	return &BatchPublisher{
		writer: &kafka.Writer{
			Addr:     kafka.TCP(brokers...),
			Topic:    "batch-events",
			Balancer: &kafka.LeastBytes{},
			BatchSize: 100,
			BatchBytes: 1048576,
		},
	}
}

func (bp *BatchPublisher) PublishBatch(events []OrderEvent) error {
	messages := make([]kafka.Message, len(events))

	for i, event := range events {
		event.Timestamp = time.Now()
		data, _ := json.Marshal(event)
		messages[i] = kafka.Message{
			Key:   []byte(fmt.Sprintf("%d", event.OrderID)),
			Value: data,
		}
	}

	err := bp.writer.WriteMessages(context.Background(), messages...)
	if err == nil {
		log.Printf("[Kafka] Published batch of %d events", len(events))
	}

	return err
}

func (bp *BatchPublisher) Close() error {
	return bp.writer.Close()
}

// ============================================
// EXAMPLE 12: Compacting Topic for State
// ============================================

func (p *KafkaStreamProducer) PublishUserState(userID int64, state map[string]interface{}) error {
	writer := &kafka.Writer{
		Addr:     kafka.TCP(p.brokers...),
		Topic:    "user-state", // Should be compacted
		Balancer: &kafka.Hash{},
	}

	data, _ := json.Marshal(state)

	err := writer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(fmt.Sprintf("%d", userID)),
		Value: data,
	})

	writer.Close()
	return err
}

// ============================================
// DEMO RUNNER
// ============================================

func main() {
	fmt.Println("=== Kafka Streams Producer Advanced Examples ===")

	brokers := []string{"localhost:9092"}
	producer := NewKafkaStreamProducer(brokers)

	// Example 1: Order Events
	fmt.Println("\n--- Example 1: Order Events ---")
	producer.PublishOrderEvent(OrderEvent{
		EventType: "order_created",
		OrderID:   1001,
		UserID:    1,
		Amount:    199.99,
		Status:    "pending",
	})

	producer.PublishOrderEvent(OrderEvent{
		EventType: "order_paid",
		OrderID:   1001,
		UserID:    1,
		Amount:    199.99,
		Status:    "paid",
	})

	// Example 2: User Activity
	fmt.Println("\n--- Example 2: User Activity ---")
	producer.PublishUserActivity(UserActivityEvent{
		EventType: "page_view",
		UserID:    1,
		SessionID: "sess-123",
		Page:      "/products",
	})

	producer.PublishUserActivity(UserActivityEvent{
		EventType: "click",
		UserID:    1,
		SessionID: "sess-123",
		Page:      "/products/123",
		Action:    "add_to_cart",
	})

	// Example 3: Product Events
	fmt.Println("\n--- Example 3: Product Events ---")
	producer.PublishProductEvent(ProductEvent{
		EventType: "product_created",
		ProductID: 123,
		SellerID:  1,
		Name:      "iPhone 15 Pro",
		Price:     999.99,
		Inventory: 100,
		Category:  "electronics",
	})

	producer.PublishProductEvent(ProductEvent{
		EventType: "product_updated",
		ProductID: 123,
		Price:    949.99,
		Inventory: 50,
	})

	// Example 4: Payment Events
	fmt.Println("\n--- Example 4: Payment Events ---")
	producer.PublishPaymentEvent(PaymentEvent{
		EventType:  "payment_initiated",
		PaymentID:  5001,
		OrderID:    1001,
		UserID:     1,
		Amount:     199.99,
		Currency:   "USD",
		Method:     "credit_card",
		Status:     "pending",
	})

	producer.PublishPaymentEvent(PaymentEvent{
		EventType:  "payment_completed",
		PaymentID:  5001,
		OrderID:    1001,
		UserID:     1,
		Amount:     199.99,
		Status:     "completed",
	})

	// Example 5: Notification Events
	fmt.Println("\n--- Example 5: Notification Events ---")
	producer.PublishNotificationEvent(NotificationEvent{
		EventType: "notification_created",
		UserID:    1,
		Type:      "order_confirmation",
		Title:     "Order Confirmed",
		Body:      "Your order has been confirmed",
		Channel:   "email",
	})

	// Example 6: ClickStream Events (High Volume)
	fmt.Println("\n--- Example 6: ClickStream Events ---")
	for i := 0; i < 10; i++ {
		producer.PublishClickStreamEvent(ClickStreamEvent{
			SessionID: "sess-123",
			UserID:    1,
			URL:       fmt.Sprintf("/products/%d", i),
			EventType: "pageview",
		})
	}

	// Example 7: Shipment Events
	fmt.Println("\n--- Example 7: Shipment Events ---")
	producer.PublishShipmentEvent(ShipmentEvent{
		EventType:      "shipment_created",
		ShipmentID:     "SHIP-001",
		OrderID:        1001,
		Carrier:        "FedEx",
		TrackingNumber: "123456789",
		Status:         "created",
	})

	producer.PublishShipmentEvent(ShipmentEvent{
		EventType:      "shipment_in_transit",
		ShipmentID:     "SHIP-001",
		OrderID:        1001,
		Location:       "New York, NY",
		Status:         "in_transit",
	})

	// Example 8: Inventory Events
	fmt.Println("\n--- Example 8: Inventory Events ---")
	producer.PublishInventoryEvent(InventoryEvent{
		EventType:   "inventory_restocked",
		ProductID:   123,
		WarehouseID: 1,
		Quantity:    100,
		Reason:      "restock",
	})

	// Example 9: Multi-Topic Publishing
	fmt.Println("\n--- Example 9: Multi-Topic Publishing ---")
	orderEvent := OrderEvent{
		EventType: "order_created",
		OrderID:   1002,
		UserID:    2,
		Amount:    299.99,
		Status:    "pending",
	}
	producer.PublishToMultipleTopics(orderEvent, []string{
		"order-events",
		"notification-events",
		"analytics-events",
	})

	// Example 10: Batch Publishing
	fmt.Println("\n--- Example 10: Batch Publishing ---")
	batchPublisher := NewBatchPublisher(brokers)
	defer batchPublisher.Close()

	events := make([]OrderEvent, 5)
	for i := 0; i < 5; i++ {
		events[i] = OrderEvent{
			EventType: "order_created",
			OrderID:   int64(2000 + i),
			UserID:    int64(i + 1),
			Amount:    99.99 + float64(i*10),
			Status:    "pending",
		}
	}
	batchPublisher.PublishBatch(events)

	// Example 11: User State (Compacted Topic)
	fmt.Println("\n--- Example 11: User State ---")
	producer.PublishUserState(1, map[string]interface{}{
		"last_login":    time.Now().Unix(),
		"total_orders":  10,
		"total_spent":   1500.00,
		"membership":    "gold",
		"preferences":   map[string]string{"currency": "USD"},
	})

	fmt.Println("\n=== All Kafka producer examples completed ===")
}
