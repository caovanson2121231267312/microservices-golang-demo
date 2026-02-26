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
// EVENT-DRIVEN ARCHITECTURE - Complete Implementation
// ============================================

/*
Event-Driven Architecture Patterns
================================

1. Event Sourcing: Store all state changes as events
2. CQRS: Separate read/write models
3. Saga: Distributed transactions
4. Event Notification: Simple event propagation
5. Event-Carried State Transfer: Events carry necessary data

This implementation demonstrates Event Sourcing with Kafka.
*/

// ============================================
// DOMAIN EVENTS
// ============================================

type EventType string

const (
	// User Events
	EventUserCreated     EventType = "USER.CREATED"
	EventUserUpdated     EventType = "USER.UPDATED"
	EventUserDeleted     EventType = "USER.DELETED"
	EventUserLoggedIn    EventType = "USER.LOGGED_IN"

	// Order Events
	EventOrderCreated    EventType = "ORDER.CREATED"
	EventOrderUpdated    EventType = "ORDER.UPDATED"
	EventOrderCancelled  EventType = "ORDER.CANCELLED"
	EventOrderCompleted  EventType = "ORDER.COMPLETED"

	// Payment Events
	EventPaymentInitiated   EventType = "PAYMENT.INITIATED"
	EventPaymentCompleted  EventType = "PAYMENT.COMPLETED"
	EventPaymentFailed     EventType = "PAYMENT.FAILED"
	EventPaymentRefunded    EventType = "PAYMENT.REFUNDED"

	// Inventory Events
	EventInventoryReserved   EventType = "INVENTORY.RESERVED"
	EventInventoryReleased EventType = "INVENTORY.RELEASED"
	EventInventoryUpdated   EventType = "INVENTORY.UPDATED"

	// Shipment Events
	EventShipmentCreated   EventType = "SHIPMENT.CREATED"
	EventShipmentDelivered EventType = "SHIPMENT.DELIVERED"

	// Notification Events
	EventNotificationSent EventType = "NOTIFICATION.SENT"
)

// Base Event Structure
type BaseEvent struct {
	EventID      string                 `json:"event_id"`
	EventType    EventType              `json:"event_type"`
	AggregateID string                 `json:"aggregate_id"`
	AggregateType string                `json:"aggregate_type"`
	Version     int                    `json:"version"`
	Timestamp   time.Time              `json:"timestamp"`
	Metadata    map[string]interface{} `json:"metadata,omitempty"`
	CausedBy    string                `json:"caused_by,omitempty"`
}

// ============================================
// AGGREGATE - Order Aggregate Example
// ============================================

type OrderAggregate struct {
	ID          string    `json:"id"`
	UserID      int64     `json:"user_id"`
	Status      string    `json:"status"`
	TotalAmount float64   `json:"total_amount"`
	Items       []OrderItem `json:"items"`
	Version     int       `json:"version"`
	Events      []BaseEvent `json:"-"`
}

type OrderItem struct {
	ProductID string  `json:"product_id"`
	Name      string  `json:"name"`
	Quantity  int     `json:"quantity"`
	Price     float64 `json:"price"`
}

// Apply events to reconstruct state
func (o *OrderAggregate) Apply(event BaseEvent) {
	switch event.EventType {
	case EventOrderCreated:
		data := event.Metadata
		o.ID = event.AggregateID
		o.UserID = int64(data["user_id"].(float64))
		o.TotalAmount = data["total_amount"].(float64)
		o.Status = "CREATED"

	case EventOrderUpdated:
		if status, ok := event.Metadata["status"].(string); ok {
			o.Status = status
		}

	case EventPaymentCompleted:
		o.Status = "PAID"

	case EventOrderCancelled:
		o.Status = "CANCELLED"
	}

	o.Version++
}

// ============================================
// EVENT STORE
// ============================================

type EventStore struct {
	producer *kafka.Writer
	// In production, use database
	events map[string][]BaseEvent
}

func NewEventStore(brokers []string) *EventStore {
	producer := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    "events",
		Balancer: &kafka.Hash{},
	}

	return &EventStore{
		producer: producer,
		events:   make(map[string][]BaseEvent),
	}
}

// Append events to store
func (es *EventStore) Append(event BaseEvent) error {
	// Store in memory (use DB in production)
	es.events[event.AggregateID] = append(es.events[event.AggregateID], event)

	// Publish to Kafka
	data, _ := json.Marshal(event)
	return es.producer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(event.AggregateID),
		Value: data,
	})
}

// Get events for aggregate
func (es *EventStore) GetEvents(aggregateID string) []BaseEvent {
	return es.events[aggregateID]
}

// Rebuild aggregate from events
func (es *EventStore) RebuildAggregate(aggregateID string, aggregate interface{}) {
	events := es.GetEvents(aggregateID)

	switch a := aggregate.(type) {
	case *OrderAggregate:
		for _, event := range events {
			a.Apply(event)
		}
	}
}

// ============================================
// EVENT HANDLERS
// ============================================

type EventHandler func(event BaseEvent) error

type EventRouter struct {
	handlers map[EventType][]EventHandler
}

func NewEventRouter() *EventRouter {
	return &EventRouter{
		handlers: make(map[EventType][]EventHandler),
	}
}

func (r *EventRouter) Subscribe(eventType EventType, handler EventHandler) {
	r.handlers[eventType] = append(r.handlers[eventType], handler)
}

func (r *EventRouter) Route(event BaseEvent) error {
	handlers := r.handlers[event.EventType]

	for _, handler := range handlers {
		if err := handler(event); err != nil {
			log.Printf("[EventRouter] Error handling event %s: %v", event.EventType, err)
			return err
		}
	}

	return nil
}

// ============================================
// EXAMPLE EVENT HANDLERS
// ============================================

func HandleOrderCreated(event BaseEvent) error {
	log.Printf("[Handler] Order created: %s, User: %v, Amount: %v",
		event.AggregateID,
		event.Metadata["user_id"],
		event.Metadata["total_amount"])
	return nil
}

func HandleInventoryReservation(event BaseEvent) error {
	log.Printf("[Handler] Inventory reserved: Product %v, Quantity: %v",
		event.Metadata["product_id"],
		event.Metadata["quantity"])
	return nil
}

func HandlePaymentCompleted(event BaseEvent) error {
	log.Printf("[Handler] Payment completed: Order %s, Amount: %v",
		event.AggregateID,
		event.Metadata["amount"])
	return nil
}

func HandleNotification(event BaseEvent) error {
	log.Printf("[Handler] Sending notification: Type %s, User: %v",
		event.Metadata["type"],
		event.Metadata["user_id"])
	return nil
}

func HandleAnalytics(event BaseEvent) error {
	log.Printf("[Handler] Recording analytics: Event %s", event.EventType)
	return nil
}

// ============================================
// EVENT PROJECTOR - Materialized Views
// ============================================

type Projection struct {
	Name  string
	Event Handler
}

type Projectionist struct {
	projections []Projection
}

func NewProjectionist() *Projectionist {
	return &Projectionist{
		projections: []Projection{},
	}
}

func (p *Projectionist) Register(name string, handler EventHandler) {
	p.projections = append(p.projections, Projection{
		Name:  name,
		Event: handler,
	})
}

func (p *Projectionist) Project(event BaseEvent) {
	for _, projection := range p.projections {
		if err := projection.Event(event); err != nil {
			log.Printf("[Projectionist] Error in projection %s: %v", projection.Name, err)
		}
	}
}

// ============================================
// REACTIVE EVENT PROCESSING
// ============================================

type EventProcessor struct {
	router      *EventRouter
	projectionist *Projectionist
	eventStore  *EventStore
}

func NewEventProcessor(brokers []string) *EventProcessor {
	router := NewEventRouter()
	projectionist := NewProjectionist()
	eventStore := NewEventStore(brokers)

	// Subscribe handlers
	router.Subscribe(EventOrderCreated, HandleOrderCreated)
	router.Subscribe(EventOrderCreated, HandleInventoryReservation)
	router.Subscribe(EventPaymentCompleted, HandlePaymentCompleted)
	router.Subscribe(EventOrderCreated, HandleNotification)
	router.Subscribe(EventPaymentCompleted, HandleAnalytics)

	// Register projections
	projectionist.Register("order_analytics", HandleAnalytics)
	projectionist.Register("notification_service", HandleNotification)

	return &EventProcessor{
		router:       router,
		projectionist: projectionist,
		eventStore:   eventStore,
	}
}

// Process event through router and projections
func (ep *EventProcessor) Process(event BaseEvent) error {
	log.Printf("[Processor] Processing event: %s (ID: %s)", event.EventType, event.EventID)

	// Route to handlers
	if err := ep.router.Route(event); err != nil {
		log.Printf("[Processor] Router error: %v", err)
		return err
	}

	// Project to materialized views
	ep.projectionist.Project(event)

	// Store event
	if err := ep.eventStore.Append(event); err != nil {
		log.Printf("[Processor] Store error: %v", err)
		return err
	}

	return nil
}

// ============================================
// KAFKA CONSUMER - Event Processor
// ============================================

type KafkaEventConsumer struct {
	reader     *kafka.Reader
	processor *EventProcessor
}

func NewKafkaEventConsumer(brokers []string, groupID string) *KafkaEventConsumer {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    "events",
		GroupID:  groupID,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	return &KafkaEventConsumer{
		reader:     reader,
		processor: NewEventProcessor(brokers),
	}
}

func (c *KafkaEventConsumer) Start(ctx context.Context) {
	log.Println("[KafkaConsumer] Starting event consumer...")

	for {
		select {
		case <-ctx.Done():
			log.Println("[KafkaConsumer] Stopping...")
			c.reader.Close()
			return
		default:
			msg, err := c.reader.ReadMessage(ctx)
			if err != nil {
				continue
			}

			var event BaseEvent
			if err := json.Unmarshal(msg.Value, &event); err != nil {
				log.Printf("[KafkaConsumer] Error unmarshaling: %v", err)
				continue
			}

			c.processor.Process(event)
		}
	}
}

// ============================================
// DOMAIN COMMANDS
// ============================================

type CommandHandler struct {
	eventStore *EventStore
}

func NewCommandHandler(brokers []string) *CommandHandler {
	return &CommandHandler{
		eventStore: NewEventStore(brokers),
	}
}

// Create Order Command
type CreateOrderCommand struct {
	OrderID     string
	UserID      int64
	Items       []OrderItem
	TotalAmount float64
}

func (ch *CommandHandler) HandleCreateOrder(cmd CreateOrderCommand) ([]BaseEvent, error) {
	var events []BaseEvent

	// Event 1: Create Order
	orderCreated := BaseEvent{
		EventID:       generateEventID(),
		EventType:     EventOrderCreated,
		AggregateID:   cmd.OrderID,
		AggregateType: "Order",
		Version:       1,
		Timestamp:     time.Now(),
		Metadata: map[string]interface{}{
			"user_id":      cmd.UserID,
			"total_amount": cmd.TotalAmount,
			"items":        cmd.Items,
		},
	}
	events = append(events, orderCreated)

	// Event 2: Reserve Inventory (for each item)
	for _, item := range cmd.Items {
		inventoryReserved := BaseEvent{
			EventID:       generateEventID(),
			EventType:     EventInventoryReserved,
			AggregateID:   item.ProductID,
			AggregateType: "Inventory",
			Version:       1,
			Timestamp:    time.Now(),
			CausedBy:     orderCreated.EventID,
			Metadata: map[string]interface{}{
				"order_id":  cmd.OrderID,
				"product_id": item.ProductID,
				"quantity":  item.Quantity,
			},
		}
		events = append(events, inventoryReserved)
	}

	return events, nil
}

// Process Payment Command
type ProcessPaymentCommand struct {
	OrderID string
	Amount  float64
}

func (ch *CommandHandler) HandleProcessPayment(cmd ProcessPaymentCommand) ([]BaseEvent, error) {
	events := []BaseEvent{
		{
			EventID:       generateEventID(),
			EventType:     EventPaymentCompleted,
			AggregateID:   cmd.OrderID,
			AggregateType: "Payment",
			Version:       1,
			Timestamp:    time.Now(),
			Metadata: map[string]interface{}{
				"order_id": cmd.OrderID,
				"amount":   cmd.Amount,
				"method":   "credit_card",
			},
		},
	}

	return events, nil
}

// Cancel Order Command
type CancelOrderCommand struct {
	OrderID string
	Reason  string
}

func (ch *CommandHandler) HandleCancelOrder(cmd CancelOrderCommand) ([]BaseEvent, error) {
	events := []BaseEvent{
		{
			EventID:       generateEventID(),
			EventType:     EventOrderCancelled,
			AggregateID:   cmd.OrderID,
			AggregateType: "Order",
			Version:       1,
			Timestamp:    time.Now(),
			Metadata: map[string]interface{}{
				"reason": cmd.Reason,
			},
		},
	}

	return events, nil
}

// ============================================
// COMMAND DISPATCHER
// ============================================

type CommandDispatcher struct {
	handlers   map[string]interface{}
	eventStore *EventStore
}

func NewCommandDispatcher(brokers []string) *CommandDispatcher {
	return &CommandDispatcher{
		handlers:   make(map[string]interface{}),
		eventStore: NewEventStore(brokers),
	}
}

func (cd *CommandDispatcher) Register(commandType string, handler interface{}) {
	cd.handlers[commandType] = handler
}

func (cd *CommandDispatcher) Dispatch(command interface{}) error {
	var events []BaseEvent
	var err error

	switch cmd := command.(type) {
	case CreateOrderCommand:
		handler := cd.handlers["CreateOrder"].(func(CreateOrderCommand) ([]BaseEvent, error))
		events, err = handler(cmd)

	case ProcessPaymentCommand:
		handler := cd.handlers["ProcessPayment"].(func(ProcessPaymentCommand) ([]BaseEvent, error))
		events, err = handler(cmd)

	case CancelOrderCommand:
		handler := cd.handlers["CancelOrder"].(func(CancelOrderCommand) ([]BaseEvent, error))
		events, err = handler(cmd)
	}

	// Save all events
	for _, event := range events {
		if err := cd.eventStore.Append(event); err != nil {
			return err
		}
	}

	return nil
}

// ============================================
// ADVANCED PATTERNS DEMO
// ============================================

func main() {
	fmt.Println("=== Event-Driven Architecture Demo ===")

	brokers := []string{"localhost:9092"}
	processor := NewEventProcessor(brokers)

	// ============================================
	// DEMO 1: Create Order Flow
	// ============================================
	fmt.Println("\n--- Demo 1: Order Creation Flow ---")

	orderID := "ORD-001"
	userID := int64(123)

	// Create order with items
	items := []OrderItem{
		{ProductID: "PROD-1", Name: "iPhone 15", Quantity: 1, Price: 999.99},
		{ProductID: "PROD-2", Name: "AirPods Pro", Quantity: 2, Price: 249.99},
	}
	totalAmount := 999.99 + (2 * 249.99)

	// Simulate order creation
	events := []BaseEvent{
		{
			EventID:       generateEventID(),
			EventType:     EventOrderCreated,
			AggregateID:   orderID,
			AggregateType: "Order",
			Version:       1,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"user_id":      userID,
				"total_amount": totalAmount,
				"items":        items,
			},
		},
		{
			EventID:       generateEventID(),
			EventType:     EventInventoryReserved,
			AggregateID:   "PROD-1",
			AggregateType: "Inventory",
			Version:       1,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"order_id":  orderID,
				"product_id": "PROD-1",
				"quantity":  1,
			},
		},
		{
			EventID:       generateEventID(),
			EventType:     EventInventoryReserved,
			AggregateID:   "PROD-2",
			AggregateType: "Inventory",
			Version:       1,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"order_id":  orderID,
				"product_id": "PROD-2",
				"quantity":  2,
			},
		},
		{
			EventID:       generateEventID(),
			EventType:     EventNotificationSent,
			AggregateID:   fmt.Sprintf("NOTIF-%s", orderID),
			AggregateType: "Notification",
			Version:       1,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"user_id": userID,
				"type":    "order_confirmation",
				"channel": "email",
			},
		},
	}

	// Process all events
	for _, event := range events {
		processor.Process(event)
	}

	// ============================================
	// DEMO 2: Payment Completion
	// ============================================
	fmt.Println("\n--- Demo 2: Payment Completion ---")

	paymentEvents := []BaseEvent{
		{
			EventID:       generateEventID(),
			EventType:     EventPaymentCompleted,
			AggregateID:   orderID,
			AggregateType: "Payment",
			Version:       1,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"order_id": orderID,
				"amount":   totalAmount,
				"method":   "credit_card",
			},
		},
		{
			EventID:       generateEventID(),
			EventType:     EventNotificationSent,
			AggregateID:   "NOTIF-PAY-001",
			AggregateType: "Notification",
			Version:       1,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"user_id": userID,
				"type":    "payment_confirmation",
				"channel": "email",
			},
		},
	}

	for _, event := range paymentEvents {
		processor.Process(event)
	}

	// ============================================
	// DEMO 3: Order Cancellation
	// ============================================
	fmt.Println("\n--- Demo 3: Order Cancellation ---")

	cancelEvents := []BaseEvent{
		{
			EventID:       generateEventID(),
			EventType:     EventOrderCancelled,
			AggregateID:   orderID,
			AggregateType: "Order",
			Version:       2,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"reason": "Customer requested cancellation",
			},
		},
		{
			EventID:       generateEventID(),
			EventType:     EventInventoryReleased,
			AggregateID:   "PROD-1",
			AggregateType: "Inventory",
			Version:       2,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"order_id":  orderID,
				"product_id": "PROD-1",
				"quantity":  1,
				"reason":    "Order cancelled",
			},
		},
		{
			EventID:       generateEventID(),
			EventType:     EventInventoryReleased,
			AggregateID:   "PROD-2",
			AggregateType: "Inventory",
			Version:       2,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"order_id":  orderID,
				"product_id": "PROD-2",
				"quantity":  2,
				"reason":    "Order cancelled",
			},
		},
		{
			EventID:       generateEventID(),
			EventType:     EventPaymentRefunded,
			AggregateID:   orderID,
			AggregateType: "Payment",
			Version:       2,
			Timestamp:     time.Now(),
			Metadata: map[string]interface{}{
				"order_id": orderID,
				"amount":   totalAmount,
				"reason":   "Order cancelled",
			},
		},
	}

	for _, event := range cancelEvents {
		processor.Process(event)
	}

	// ============================================
	// DEMO 4: Rebuild Aggregate from Events
	// ============================================
	fmt.Println("\n--- Demo 4: Rebuild Aggregate from Events ---")

	eventStore := NewEventStore(brokers)

	// Add events to store
	for _, event := range append(append(events, paymentEvents...), cancelEvents...) {
		eventStore.Append(event)
	}

	// Rebuild order aggregate
	order := &OrderAggregate{}
	eventStore.RebuildAggregate(orderID, order)

	fmt.Printf("Rebuilt Order Aggregate:\n")
	fmt.Printf("  ID: %s\n", order.ID)
	fmt.Printf("  UserID: %d\n", order.UserID)
	fmt.Printf("  Status: %s\n", order.Status)
	fmt.Printf("  Total Amount: %.2f\n", order.TotalAmount)
	fmt.Printf("  Version: %d\n", order.Version)

	// ============================================
	// DEMO 5: Command Handler
	// ============================================
	fmt.Println("\n--- Demo 5: Command Handler ---")

	cmdHandler := NewCommandHandler(brokers)

	// Handle create order command
	cmd := CreateOrderCommand{
		OrderID:     "ORD-002",
		UserID:      456,
		Items:       []OrderItem{{ProductID: "PROD-3", Name: "MacBook", Quantity: 1, Price: 1999.99}},
		TotalAmount: 1999.99,
	}

	orderEvents, _ := cmdHandler.HandleCreateOrder(cmd)
	fmt.Printf("Generated %d events for order %s\n", len(orderEvents), cmd.OrderID)

	for _, event := range orderEvents {
		eventStore.Append(event)
		processor.Process(event)
	}

	fmt.Println("\n=== Event-Driven Architecture Demo Complete ===")
}

func generateEventID() string {
	return fmt.Sprintf("evt-%d", time.Now().UnixNano())
}
