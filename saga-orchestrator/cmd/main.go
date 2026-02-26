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
// SAGA ORCHESTRATOR - Advanced Pattern Implementation
// ============================================

/*
Saga Pattern Implementation
==========================

The Saga pattern is used for managing distributed transactions across multiple services.
Instead of ACID transactions, we use a sequence of local transactions with compensation.

Saga Types:
1. Choreography - Services emit and listen to events
2. Orchestration - Central coordinator controls the flow

This implementation uses Orchestration approach for better control.
*/

// ============================================
// SAGA DEFINITIONS
// ============================================

type SagaState string

const (
	SagaStatePending      SagaState = "PENDING"
	SagaStateRunning     SagaState = "RUNNING"
	SagaStateCompleted    SagaState = "COMPLETED"
	SagaStateCompensating SagaState = "COMPENSATING"
	SagaStateCompensated  SagaState = "COMPENSATED"
	SagaStateFailed       SagaState = "FAILED"
)

type SagaStepState string

const (
	StepStatePending     SagaStepState = "PENDING"
	StepStateExecuting   SagaStepState = "EXECUTING"
	StepStateCompleted   SagaStepState = "COMPLETED"
	StepStateFailed     SagaStepState = "FAILED"
	StepStateCompensating SagaStepState = "COMPENSATING"
	StepStateCompensated SagaStepState = "COMPENSATED"
)

type Saga struct {
	ID            string      `json:"saga_id"`
	Type          string      `json:"saga_type"`
	State         SagaState   `json:"state"`
	Payload       interface{} `json:"payload"`
	CurrentStep   int         `json:"current_step"`
	Steps         []SagaStep  `json:"steps"`
	StartedAt     time.Time   `json:"started_at"`
	CompletedAt   *time.Time  `json:"completed_at,omitempty"`
	Error         string      `json:"error,omitempty"`
	CompensatedBy string      `json:"compensated_by,omitempty"`
}

type SagaStep struct {
	Name          string        `json:"name"`
	Service       string        `json:"service"`
	Action        string        `json:"action"`
	Compensation  string        `json:"compensation"`
	Payload       interface{}   `json:"payload"`
	State         SagaStepState `json:"state"`
	Error         string        `json:"error,omitempty"`
	StartedAt     *time.Time   `json:"started_at,omitempty"`
	CompletedAt   *time.Time   `json:"completed_at,omitempty"`
	Result        interface{}  `json:"result,omitempty"`
}

// ============================================
// ORDER CREATION SAGA
// ============================================

/*
OrderCreationSaga - Example of complex saga flow

Steps:
1. ReserveInventory (service: inventory)
2. CreateOrder (service: order)
3. ProcessPayment (service: payment)
4. CreateShipment (service: shipping)
5. SendNotification (service: notification)

Compensations (rollback):
1. ReleaseInventory
2. CancelOrder
3. RefundPayment
4. CancelShipment
*/

func NewOrderCreationSaga(orderData map[string]interface{}) *Saga {
	sagaID := generateSagaID("order")

	steps := []SagaStep{
		{
			Name:         "ReserveInventory",
			Service:      "inventory-service",
			Action:       "ReserveInventory",
			Compensation: "ReleaseInventory",
			Payload:      orderData["items"],
		},
		{
			Name:         "CreateOrder",
			Service:      "order-service",
			Action:       "CreateOrder",
			Compensation: "CancelOrder",
			Payload:      orderData,
		},
		{
			Name:         "ProcessPayment",
			Service:      "payment-service",
			Action:       "ProcessPayment",
			Compensation: "RefundPayment",
			Payload:      map[string]interface{}{
				"order_id": orderData["order_id"],
				"amount":   orderData["total_amount"],
			},
		},
		{
			Name:         "CreateShipment",
			Service:      "shipping-service",
			Action:       "CreateShipment",
			Compensation: "CancelShipment",
			Payload:      orderData,
		},
		{
			Name:         "SendNotification",
			Service:      "notification-service",
			Action:       "SendOrderConfirmation",
			Compensation: "", // No compensation needed
			Payload:      orderData,
		},
	}

	return &Saga{
		ID:          sagaID,
		Type:        "ORDER_CREATION",
		State:       SagaStatePending,
		Payload:     orderData,
		CurrentStep: 0,
		Steps:       steps,
		StartedAt:   time.Now(),
	}
}

// ============================================
// SAGA ORCHESTRATOR
// ============================================

type SagaOrchestrator struct {
	kafkaProducer *kafka.Writer
	// In-memory store for demo - use Redis/DB in production
	sagas map[string]*Saga
}

func NewSagaOrchestrator(brokers []string) *SagaOrchestrator {
	producer := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    "saga.commands",
		Balancer: &kafka.LeastBytes{},
	}

	return &SagaOrchestrator{
		kafkaProducer: producer,
		sagas:        make(map[string]*Saga),
	}
}

func (o *SagaOrchestrator) StartSaga(saga *Saga) error {
	log.Printf("[Saga] Starting saga: %s (type: %s)", saga.ID, saga.Type)

	saga.State = SagaStateRunning
	o.sagas[saga.ID] = saga

	// Start executing first step
	return o.executeNextStep(saga)
}

func (o *SagaOrchestrator) executeNextStep(saga *Saga) error {
	// Check if all steps completed
	if saga.CurrentStep >= len(saga.Steps) {
		return o.completeSaga(saga)
	}

	step := &saga.Steps[saga.CurrentStep]
	log.Printf("[Saga %s] Executing step %d: %s (service: %s)",
		saga.ID, saga.CurrentStep+1, step.Name, step.Service)

	step.State = StepStateExecuting
	now := time.Now()
	step.StartedAt = &now

	// Send command to service via Kafka
	command := SagaCommand{
		SagaID:   saga.ID,
		StepName: step.Name,
		Action:   step.Action,
		Service:  step.Service,
		Payload:  step.Payload,
		CommandType: "EXECUTE",
	}

	// In production, send via Kafka
	o.sendCommand(command)

	// For demo, simulate success after delay
	go o.simulateStepCompletion(saga, step)

	return nil
}

func (o *SagaOrchestrator) simulateStepCompletion(saga *Saga, step *SagaStep) {
	time.Sleep(500 * time.Millisecond)

	step.State = StepStateCompleted
	now := time.Now()
	step.CompletedAt = &now
	step.Result = map[string]interface{}{
		"success": true,
		"data":    "simulated result",
	}

	log.Printf("[Saga %s] Step %d completed: %s", saga.ID, saga.CurrentStep+1, step.Name)

	// Move to next step
	saga.CurrentStep++
	o.executeNextStep(saga)
}

func (o *SagaOrchestrator) completeSaga(saga *Saga) error {
	log.Printf("[Saga %s] Saga completed successfully!", saga.ID)

	saga.State = SagaStateCompleted
	now := time.Now()
	saga.CompletedAt = &now

	// Publish completion event
	event := SagaEvent{
		SagaID:     saga.ID,
		Type:       "SAGA_COMPLETED",
		SagaType:   saga.Type,
		SagaState:  string(saga.State),
		CompletedAt: now,
	}

	o.publishEvent("saga.events", event)

	return nil
}

func (o *SagaOrchestrator) HandleStepFailure(sagaID string, errorMsg string) error {
	saga, ok := o.sagas[sagaID]
	if !ok {
		return fmt.Errorf("saga not found: %s", sagaID)
	}

	log.Printf("[Saga %s] Step failed: %s", sagaID, errorMsg)

	// Mark current step as failed
	if saga.CurrentStep < len(saga.Steps) {
		step := &saga.Steps[saga.CurrentStep]
		step.State = StepStateFailed
		step.Error = errorMsg
	}

	// Start compensation
	return o.compensateSaga(saga, errorMsg)
}

func (o *SagaOrchestrator) compensateSaga(saga *Saga, reason string) error {
	log.Printf("[Saga %s] Starting compensation for: %s", saga.ID, reason)

	saga.State = SagaStateCompensating
	saga.CompensatedBy = reason

	// Execute compensation steps in reverse order
	// Skip the last completed step (which caused failure)
	for i := saga.CurrentStep - 1; i >= 0; i-- {
		step := &saga.Steps[i]

		// Skip if no compensation defined
		if step.Compensation == "" {
			continue
		}

		log.Printf("[Saga %s] Compensating step %d: %s", saga.ID, i+1, step.Compensation)

		step.State = StepStateCompensating

		// Send compensation command
		command := SagaCommand{
			SagaID:   saga.ID,
			StepName: step.Name,
			Action:   step.Compensation,
			Service:  step.Service,
			Payload:  step.Result,
			CommandType: "COMPENSATE",
		}

		o.sendCommand(command)

		// Simulate compensation
		time.Sleep(200 * time.Millisecond)
		step.State = StepStateCompensated
	}

	saga.State = SagaStateCompensated
	now := time.Now()
	saga.CompletedAt = &now

	// Publish compensation event
	event := SagaEvent{
		SagaID:     saga.ID,
		Type:       "SAGA_COMPENSATED",
		SagaType:   saga.Type,
		SagaState:  string(saga.State),
		CompletedAt: now,
		Error:      reason,
	}

	o.publishEvent("saga.events", event)

	return nil
}

func (o *SagaOrchestrator) GetSaga(sagaID string) (*Saga, error) {
	saga, ok := o.sagas[sagaID]
	if !ok {
		return nil, fmt.Errorf("saga not found: %s", sagaID)
	}
	return saga, nil
}

// ============================================
// KAFKA MESSAGES
// ============================================

type SagaCommand struct {
	SagaID      string      `json:"saga_id"`
	StepName    string      `json:"step_name"`
	Action      string      `json:"action"`
	Service     string      `json:"service"`
	Payload     interface{} `json:"payload"`
	CommandType string      `json:"command_type"` // EXECUTE, COMPENSATE
}

type SagaEvent struct {
	SagaID       string      `json:"saga_id"`
	Type         string      `json:"type"`
	SagaType     string      `json:"saga_type"`
	SagaState    string      `json:"saga_state"`
	CompletedAt time.Time   `json:"completed_at"`
	Error        string      `json:"error,omitempty"`
}

func (o *SagaOrchestrator) sendCommand(cmd SagaCommand) {
	data, _ := json.Marshal(cmd)
	log.Printf("[Saga] Sending command: %s to %s", cmd.Action, cmd.Service)

	// In production, publish to Kafka
	_ = o.kafkaProducer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(cmd.SagaID),
		Value: data,
	})
}

func (o *SagaOrchestrator) publishEvent(topic string, event SagaEvent) {
	data, _ := json.Marshal(event)
	log.Printf("[Saga] Publishing event: %s for saga %s", event.Type, event.SagaID)

	// In production, publish to Kafka
	_ = o.kafkaProducer.WriteMessages(context.Background(), kafka.Message{
		Key:   []byte(event.SagaID),
		Value: data,
	})
}

// ============================================
// CQRS IMPLEMENTATION
// ============================================

/*
CQRS (Command Query Responsibility Segregation)
==============================================

Separate read and write operations for better performance and scalability.

Commands (Write) -> Command Handler -> Event Store
Queries (Read) -> Query Handler -> Read Models (Materialized Views)
*/

type CommandHandler struct {
	eventStore *EventStore
}

type EventStore struct {
	events map[string][]DomainEvent
}

type DomainEvent struct {
	EventID     string      `json:"event_id"`
	AggregateID string      `json:"aggregate_id"`
	EventType   string      `json:"event_type"`
	Data        interface{} `json:"data"`
	Timestamp   time.Time   `json:"timestamp"`
	Version     int         `json:"version"`
}

func NewEventStore() *EventStore {
	return &EventStore{
		events: make(map[string][]DomainEvent),
	}
}

func (es *EventStore) Append(event DomainEvent) error {
	events := es.events[event.AggregateID]
	event.Version = len(events) + 1
	es.events[event.AggregateID] = append(events, event)
	log.Printf("[CQRS] Appended event: %s to aggregate: %s", event.EventType, event.AggregateID)
	return nil
}

func (es *EventStore) GetEvents(aggregateID string) []DomainEvent {
	return es.events[aggregateID]
}

func (ch *CommandHandler) HandleCreateOrder(cmd CreateOrderCommand) error {
	event := DomainEvent{
		EventID:     generateEventID(),
		AggregateID: cmd.OrderID,
		EventType:   "OrderCreated",
		Data:        cmd,
		Timestamp:   time.Now(),
	}

	return ch.eventStore.Append(event)
}

func (ch *CommandHandler) HandleUpdateOrderStatus(cmd UpdateOrderStatusCommand) error {
	event := DomainEvent{
		EventID:     generateEventID(),
		AggregateID: cmd.OrderID,
		EventType:   "OrderStatusUpdated",
		Data:        cmd,
		Timestamp:   time.Now(),
	}

	return ch.eventStore.Append(event)
}

// Read Model - Materialized View
type OrderReadModel struct {
	OrderID     string    `json:"order_id"`
	UserID      int64     `json:"user_id"`
	Status      string    `json:"status"`
	TotalAmount float64   `json:"total_amount"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
	Items       []Item    `json:"items"`
}

type Item struct {
	ProductID   string  `json:"product_id"`
	ProductName string  `json:"product_name"`
	Quantity    int     `json:"quantity"`
	Price       float64 `json:"price"`
}

type QueryHandler struct {
	readModels map[string]*OrderReadModel
}

func NewQueryHandler() *QueryHandler {
	return &QueryHandler{
		readModels: make(map[string]*OrderReadModel),
	}
}

// Rebuild read model from events
func (qh *QueryHandler) RebuildReadModel(orderID string, events []DomainEvent) *OrderReadModel {
	readModel := &OrderReadModel{}

	for _, event := range events {
		switch event.EventType {
		case "OrderCreated":
			if cmd, ok := event.Data.(CreateOrderCommand); ok {
				readModel.OrderID = cmd.OrderID
				readModel.UserID = cmd.UserID
				readModel.Status = "PENDING"
				readModel.TotalAmount = cmd.TotalAmount
				readModel.CreatedAt = event.Timestamp
			}
		case "OrderStatusUpdated":
			if cmd, ok := event.Data.(UpdateOrderStatusCommand); ok {
				readModel.Status = cmd.NewStatus
				readModel.UpdatedAt = event.Timestamp
			}
		}
	}

	qh.readModels[orderID] = readModel
	return readModel
}

func (qh *QueryHandler) GetOrder(orderID string) (*OrderReadModel, bool) {
	model, ok := qh.readModels[orderID]
	return model, ok
}

// Commands
type CreateOrderCommand struct {
	OrderID     string
	UserID      int64
	Items       []Item
	TotalAmount float64
}

type UpdateOrderStatusCommand struct {
	OrderID    string
	NewStatus  string
	UpdatedBy  int64
}

// ============================================
// OUTBOX PATTERN
// ============================================

/*
Outbox Pattern
==============

Ensures reliability by storing events in the same transaction as domain changes.

Process:
1. Save domain changes + outbox messages in single DB transaction
2. Background job reads outbox and publishes to message broker
3. Mark outbox messages as published (or delete)

This guarantees at-least-once delivery with eventual consistency.
*/

type OutboxRecord struct {
	ID        string      `json:"id"`
	EventType string      `json:"event_type"`
	Payload   interface{} `json:"payload"`
	CreatedAt time.Time   `json:"created_at"`
	Processed bool        `json:"processed"`
}

type OutboxProcessor struct {
	outbox     []OutboxRecord
	kafkaTopic string
}

func NewOutboxProcessor(topic string) *OutboxProcessor {
	return &OutboxProcessor{
		outbox:     make([]OutboxRecord, 0),
		kafkaTopic: topic,
	}
}

func (op *OutboxProcessor) AddToOutbox(eventType string, payload interface{}) {
	record := OutboxRecord{
		ID:        generateEventID(),
		EventType: eventType,
		Payload:   payload,
		CreatedAt: time.Now(),
		Processed: false,
	}
	op.outbox = append(op.outbox, record)
	log.Printf("[Outbox] Added event: %s to outbox", eventType)
}

func (op *OutboxProcessor) ProcessOutbox() error {
	log.Printf("[Outbox] Processing %d messages", len(op.outbox))

	for i := range op.outbox {
		if op.outbox[i].Processed {
			continue
		}

		// In production: publish to Kafka
		log.Printf("[Outbox] Publishing: %s", op.outbox[i].EventType)

		// Mark as processed
		op.outbox[i].Processed = true
	}

	return nil
}

// ============================================
// DISTRIBUTED LOCKING (Redis-based)
// ============================================

/*
Distributed Lock Implementation
================================

Used for:
- Preventing double booking
- Coordinating inventory updates
- Ensuring only one service processes a task
*/

type DistributedLock struct {
	resource string
	owner    string
	ttl      time.Duration
	locked   bool
}

func AcquireLock(resource, owner string, ttl time.Duration) (*DistributedLock, error) {
	// In production, use Redis SETNX or Redlock algorithm
	lock := &DistributedLock{
		resource: resource,
		owner:    owner,
		ttl:      ttl,
		locked:   true,
	}

	log.Printf("[Lock] Acquired lock on resource: %s for: %s", resource, owner)
	return lock, nil
}

func (l *DistributedLock) Release() error {
	if !l.locked {
		return fmt.Errorf("lock not held")
	}

	log.Printf("[Lock] Released lock on resource: %s", l.resource)
	l.locked = false
	return nil
}

func (l *DistributedLock) Extend(ttl time.Duration) error {
	log.Printf("[Lock] Extended lock on resource: %s for additional: %v", l.resource, ttl)
	l.ttl = ttl
	return nil
}

// ============================================
// HELPER FUNCTIONS
// ============================================

func generateSagaID(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func generateEventID() string {
	return fmt.Sprintf("evt-%d", time.Now().UnixNano())
}

// ============================================
// DEMO
// ============================================

func main() {
	fmt.Println("=== Saga Orchestrator Demo ===")

	orchestrator := NewSagaOrchestrator([]string{"localhost:9092"})

	// Create and start order creation saga
	orderData := map[string]interface{}{
		"order_id":     "ORD-12345",
		"user_id":      1,
		"total_amount": 199.99,
		"items": []map[string]interface{}{
			{"product_id": "PROD-1", "quantity": 2},
			{"product_id": "PROD-2", "quantity": 1},
		},
	}

	saga := NewOrderCreationSaga(orderData)
	log.Printf("Created saga: %s", saga.ID)

	// Start the saga
	orchestrator.StartSaga(saga)

	// Wait for saga to complete
	time.Sleep(3 * time.Second)

	// Get saga status
	finalSaga, _ := orchestrator.GetSaga(saga.ID)
	log.Printf("\nFinal saga state: %s", finalSaga.State)

	// Demo CQRS
	fmt.Println("\n=== CQRS Demo ===")
	eventStore := NewEventStore()
	cmdHandler := &CommandHandler{eventStore: eventStore}
	queryHandler := NewQueryHandler()

	// Create order (command)
	cmdHandler.HandleCreateOrder(CreateOrderCommand{
		OrderID:     "ORD-123",
		UserID:      1,
		TotalAmount: 99.99,
		Items:       []Item{{ProductID: "P1", ProductName: "Product 1", Quantity: 1, Price: 99.99}},
	})

	// Get order (query from materialized view)
	events := eventStore.GetEvents("ORD-123")
	order := queryHandler.RebuildReadModel("ORD-123", events)
	log.Printf("Order from read model: %+v", order)

	// Demo Outbox Pattern
	fmt.Println("\n=== Outbox Pattern Demo ===")
	outbox := NewOutboxProcessor("order.events")
	outbox.AddToOutbox("OrderCreated", map[string]interface{}{"order_id": "ORD-456"})
	outbox.AddToOutbox("PaymentProcessed", map[string]interface{}{"order_id": "ORD-456", "amount": 99.99})
	outbox.ProcessOutbox()

	// Demo Distributed Lock
	fmt.Println("\n=== Distributed Lock Demo ===")
	lock, _ := AcquireLock("inventory:PROD-1", "order-service", 30*time.Second)
	lock.Release()

	fmt.Println("\n=== All Advanced Patterns Demo Complete ===")
}
