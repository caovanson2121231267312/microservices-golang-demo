package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/segmentio/kafka-go"
)

// ============================================
// KAFKA STREAMS CONSUMER - ADVANCED EXAMPLES
// ============================================

type KafkaStreamConsumer struct {
	brokers  []string
	groupID  string
	readers  map[string]*kafka.Reader
}

// ============================================
// EXAMPLE 1: Basic Consumer
// ============================================

func (c *KafkaStreamConsumer) BasicConsume(topic string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  c.brokers,
		Topic:    topic,
		GroupID:  c.groupID,
		MinBytes: 10e3, // 10KB
		MaxBytes: 10e6, // 10MB
	})

	defer reader.Close()

	fmt.Printf("[Consumer] Starting basic consume from topic: %s\n", topic)

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}

		fmt.Printf("[Consumer] Message received: topic=%s, key=%s, value=%s\n",
			msg.Topic, string(msg.Key), string(msg.Value))

		// Process message
		processMessage(msg)
	}

	return nil
}

// ============================================
// EXAMPLE 2: Consumer with Config
// ============================================

func (c *KafkaStreamConsumer) ConsumeWithConfig(topic string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        c.brokers,
		Topic:          topic,
		GroupID:        c.groupID,
		MinBytes:       10e3,
		MaxBytes:       10e6,
		CommitInterval: time.Second, // Auto-commit every second
		StartOffset:    kafka.LastOffset,
		// Partition: 0, // Read from specific partition
	})

	defer reader.Close()

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			log.Printf("[Consumer] Error: %v", err)
			continue
		}

		fmt.Printf("[Consumer] Received: %s\n", string(msg.Value))

		// Process message
		var event map[string]interface{}
		json.Unmarshal(msg.Value, &event)

		eventType, _ := event["event_type"].(string)
		fmt.Printf("  -> Event type: %s\n", eventType)
	}
}

// ============================================
// EXAMPLE 3: Manual Commit
// ============================================

func (c *KafkaStreamConsumer) ConsumeWithManualCommit(topic string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  c.brokers,
		Topic:    topic,
		GroupID:  c.groupID,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	defer reader.Close()

	for {
		msg, err := reader.FetchMessage(context.Background())
		if err != nil {
			log.Printf("[Consumer] Error: %v", err)
			break
		}

		fmt.Printf("[Consumer] Processing: %s\n", string(msg.Value))

		// Process message
		processMessage(msg)

		// Manual commit
		if err := reader.CommitMessages(context.Background(), msg); err != nil {
			log.Printf("[Consumer] Commit error: %v", err)
		} else {
			fmt.Printf("[Consumer] Committed: %s\n", msg.Topic)
		}
	}
}

// ============================================
// EXAMPLE 4: Multiple Topics
// ============================================

func (c *KafkaStreamConsumer) ConsumeMultipleTopics(topics []string) error {
	readers := make([]*kafka.Reader, len(topics))

	for i, topic := range topics {
		readers[i] = kafka.NewReader(kafka.ReaderConfig{
			Brokers: c.brokers,
			Topic:   topic,
			GroupID: c.groupID,
		})
	}

	defer func() {
		for _, r := range readers {
			r.Close()
		}
	}()

	fmt.Printf("[Consumer] Consuming from topics: %v\n", topics)

	for {
		for _, reader := range readers {
			msg, err := reader.ReadMessage(context.Background())
			if err != nil {
				continue
			}
			fmt.Printf("[Consumer] Topic %s: %s\n", msg.Topic, string(msg.Value))
		}
	}
}

// ============================================
// EXAMPLE 5: Partition Consumer
// ============================================

func (c *KafkaStreamConsumer) ConsumePartition(topic string, partition int) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   c.brokers,
		Topic:     topic,
		Partition: partition,
		// For partition consumption, don't set GroupID
	})

	defer reader.Close()

	fmt.Printf("[Consumer] Consuming partition %d from topic %s\n", partition, topic)

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}

		fmt.Printf("[Consumer] Partition %d: %s\n", msg.Partition, string(msg.Value))
	}

	return nil
}

// ============================================
// EXAMPLE 6: Seek to Specific Offset
// ============================================

func (c *KafkaStreamConsumer) ConsumeFromOffset(topic string, offset int64) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:   c.brokers,
		Topic:     topic,
		GroupID:   c.groupID,
		StartOffset: offset, // Start from specific offset
	})

	defer reader.Close()

	fmt.Printf("[Consumer] Starting from offset %d\n", offset)

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}
		fmt.Printf("[Consumer] Offset %d: %s\n", msg.Offset, string(msg.Value))
	}

	return nil
}

// ============================================
// EXAMPLE 7: Graceful Shutdown
// ============================================

func (c *KafkaStreamConsumer) ConsumeWithGracefulShutdown(topic string) error {
	ctx, cancel := context.WithCancel(context.Background())

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers,
		Topic:   topic,
		GroupID: c.groupID,
	})

	// Handle shutdown signals
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		fmt.Println("[Consumer] Shutdown signal received")
		cancel()
	}()

	fmt.Printf("[Consumer] Starting graceful consume from: %s\n", topic)

	for {
		select {
		case <-ctx.Done():
			reader.Close()
			return ctx.Err()
		default:
			msg, err := reader.FetchMessage(ctx)
			if err != nil {
				continue
			}

			fmt.Printf("[Consumer] Processing: %s\n", string(msg.Value))

			// Process message
			processMessage(msg)

			// Commit
			reader.CommitMessages(ctx, msg)
		}
	}
}

// ============================================
// EXAMPLE 8: Dead Letter Queue
// ============================================

func (c *KafkaStreamConsumer) ConsumeWithDLQ(mainTopic string, dlqTopic string) error {
	mainReader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers,
		Topic:   mainTopic,
		GroupID: c.groupID,
	})

	dlqWriter := &kafka.Writer{
		Addr:     kafka.TCP(c.brokers...),
		Topic:    dlqTopic,
		Balancer: &kafka.LeastBytes{},
	}

	defer func() {
		mainReader.Close()
		dlqWriter.Close()
	}()

	fmt.Printf("[Consumer] Consuming from %s with DLQ to %s\n", mainTopic, dlqTopic)

	for {
		msg, err := mainReader.FetchMessage(context.Background())
		if err != nil {
			break
		}

		// Try to process
		err = processWithRetry(msg)

		if err != nil {
			// Send to DLQ
			dlqWriter.WriteMessages(context.Background(), msg)
			fmt.Printf("[Consumer] Sent to DLQ: %s\n", err.Error())
		}

		mainReader.CommitMessages(context.Background(), msg)
	}

	return nil
}

// ============================================
// EXAMPLE 9: Exactly-Once with Transactions
// ============================================

func (c *KafkaStreamConsumer) ConsumeAndProcessTransactionally(topic string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers,
		Topic:   topic,
		GroupID: c.groupID,
	})

	defer reader.Close()

	for {
		msg, err := reader.FetchMessage(context.Background())
		if err != nil {
			break
		}

		// Process message
		success := processTransactionally(msg)

		if !success {
			// Don't commit - message will be redelivered
			fmt.Printf("[Consumer] Processing failed, will retry\n")
			continue
		}

		// Commit
		reader.CommitMessages(context.Background(), msg)
		fmt.Printf("[Consumer] Processed and committed: %s\n", string(msg.Value))
	}

	return nil
}

// ============================================
// EXAMPLE 10: Batch Processing
// ============================================

func (c *KafkaStreamConsumer) ConsumeBatches(topic string, batchSize int) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers,
		Topic:   topic,
		GroupID: c.groupID,
		MinBytes: 1,
		MaxBytes: 10e6,
	})

	defer reader.Close()

	fmt.Printf("[Consumer] Starting batch consume (size: %d)\n", batchSize)

	batch := make([]kafka.Message, 0, batchSize)

	for {
		msg, err := reader.FetchMessage(context.Background())
		if err != nil {
			break
		}

		batch = append(batch, msg)

		if len(batch) >= batchSize {
			// Process batch
			processBatch(batch)
			fmt.Printf("[Consumer] Processed batch of %d messages\n", len(batch))

			// Commit batch
			reader.CommitMessages(context.Background(), batch...)
			batch = batch[:0]
		}
	}

	// Process remaining
	if len(batch) > 0 {
		processBatch(batch)
		reader.CommitMessages(context.Background(), batch...)
	}

	return nil
}

// ============================================
// EXAMPLE 11: Rebalance Listener
// ============================================

func (c *KafkaStreamConsumer) ConsumeWithRebalance(topic string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers,
		Topic:   topic,
		GroupID: c.groupID,
	})

	// Note: kafka-go doesn't have native rebalance listener
	// In production, you'd use sarama for this

	defer reader.Close()

	fmt.Printf("[Consumer] Consuming with rebalance support from: %s\n", topic)

	for {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}

		fmt.Printf("[Consumer] Partition %d, Offset %d: %s\n",
			msg.Partition, msg.Offset, string(msg.Value))
	}

	return nil
}

// ============================================
// EXAMPLE 12: Consumer Lag Monitoring
// ============================================

func (c *KafkaStreamConsumer) MonitorLag(topic string) error {
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers: c.brokers,
		Topic:   topic,
		GroupID: c.groupID,
	})

	defer reader.Close()

	// Get lag info
	lag, err := reader.Lag()
	if err != nil {
		return err
	}

	fmt.Printf("[Consumer] Current lag: %d messages\n", lag)

	// Monitor continuously
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			lag, err := reader.Lag()
			if err != nil {
				continue
			}
			fmt.Printf("[Consumer] Lag: %d messages\n", lag)
		}
	}
}

// ============================================
// HELPER FUNCTIONS
// ============================================

func processMessage(msg kafka.Message) {
	var event map[string]interface{}
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		log.Printf("[Processor] Failed to unmarshal: %v", err)
		return
	}

	eventType, _ := event["event_type"].(string)
	fmt.Printf("[Processor] Processing event type: %s\n", eventType)

	// Process based on event type
	switch eventType {
	case "order_created":
		handleOrderCreated(event)
	case "order_paid":
		handleOrderPaid(event)
	case "product_viewed":
		handleProductViewed(event)
	default:
		fmt.Printf("[Processor] Unknown event type: %s\n", eventType)
	}
}

func handleOrderCreated(event map[string]interface{}) {
	orderID := event["order_id"]
	userID := event["user_id"]
	amount := event["amount"]
	fmt.Printf("  -> Created order: ID=%v, User=%v, Amount=%v\n", orderID, userID, amount)
}

func handleOrderPaid(event map[string]interface{}) {
	orderID := event["order_id"]
	status := event["status"]
	fmt.Printf("  -> Paid order: ID=%v, Status=%v\n", orderID, status)
}

func handleProductViewed(event map[string]interface{}) {
	productID := event["product_id"]
	userID := event["user_id"]
	fmt.Printf("  -> Product viewed: Product=%v, User=%v\n", productID, userID)
}

func processWithRetry(msg kafka.Message) error {
	// Simulate processing
	var event map[string]interface{}
	if err := json.Unmarshal(msg.Value, &event); err != nil {
		return err
	}

	// Simulate failure for some messages
	if event["fail"] == true {
		return fmt.Errorf("processing failed")
	}

	return nil
}

func processTransactionally(msg kafka.Message) bool {
	// Simulate transactional processing
	return true
}

func processBatch(messages []kafka.Message) {
	fmt.Printf("[BatchProcessor] Processing %d messages\n", len(messages))
	for i, msg := range messages {
		fmt.Printf("  [%d] %s\n", i, string(msg.Value))
	}
}

// ============================================
// DEMO RUNNER
// ============================================

func main() {
	fmt.Println("=== Kafka Streams Consumer Advanced Examples ===")

	brokers := []string{"localhost:9092"}
	groupID := "demo-consumer-group"

	consumer := &KafkaStreamConsumer{
		brokers: brokers,
		groupID: groupID,
	}

	// Create test topic and data
	fmt.Println("\n--- Creating test data ---")
	createTestData(brokers)

	// Example 1: Basic consume
	fmt.Println("\n--- Example 1: Basic Consume ---")
	// consumer.BasicConsume("order-events")

	// Example 2: Consume with config
	fmt.Println("\n--- Example 2: Consume With Config ---")
	// consumer.ConsumeWithConfig("order-events")

	// Example 3: Manual commit
	fmt.Println("\n--- Example 3: Manual Commit ---")
	// consumer.ConsumeWithManualCommit("order-events")

	// Example 4: Graceful shutdown
	fmt.Println("\n--- Example 4: Graceful Shutdown ---")
	// consumer.ConsumeWithGracefulShutdown("order-events")

	// Example 5: Batch processing
	fmt.Println("\n--- Example 5: Batch Processing ---")
	// consumer.ConsumeBatches("order-events", 5)

	// Example 6: Monitor lag
	fmt.Println("\n--- Example 6: Monitor Lag ---")
	// consumer.MonitorLag("order-events")

	// Demo: Process messages in this demo
	fmt.Println("\n--- Demo: Processing test messages ---")
	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  brokers,
		Topic:    "order-events",
		GroupID:  groupID,
		MinBytes: 10e3,
		MaxBytes: 10e6,
	})

	for i := 0; i < 3; i++ {
		msg, err := reader.ReadMessage(context.Background())
		if err != nil {
			break
		}
		fmt.Printf("Received: %s\n", string(msg.Value))
		reader.CommitMessages(context.Background(), msg)
	}

	reader.Close()

	fmt.Println("\n=== All Kafka consumer examples completed ===")
}

func createTestData(brokers []string) {
	// Create topics
	writer := &kafka.Writer{
		Addr:     kafka.TCP(brokers...),
		Topic:    "order-events",
		Balancer: &kafka.Hash{},
	}

	events := []map[string]interface{}{
		{"event_type": "order_created", "order_id": 1, "user_id": 1, "amount": 99.99},
		{"event_type": "order_paid", "order_id": 1, "user_id": 1, "amount": 99.99},
		{"event_type": "product_viewed", "product_id": 123, "user_id": 1},
	}

	for _, event := range events {
		data, _ := json.Marshal(event)
		writer.WriteMessages(context.Background(), kafka.Message{Value: data})
	}

	writer.Close()
	fmt.Println("Test data created")
}
