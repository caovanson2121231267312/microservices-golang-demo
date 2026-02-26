package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/go-redis/redis/v8"
)

// ============================================
// REDIS STREAMS PRODUCER EXAMPLES
// ============================================

type RedisStreamProducer struct {
	client *redis.Client
}

func NewRedisStreamProducer() *RedisStreamProducer {
	client := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
	})

	return &RedisStreamProducer{client: client}
}

func (p *RedisStreamProducer) Close() error {
	return p.client.Close()
}

// Example 1: Basic Stream Producer
func (p *RedisStreamProducer) PublishOrderEvent(orderID int, eventType string, data map[string]interface{}) error {
	ctx := context.Background()

	// Create event data
	event := map[string]interface{}{
		"event_type": eventType,
		"order_id":  orderID,
		"timestamp": time.Now().Unix(),
		"data":      data,
	}

	// Convert to Redis Stream format
	values := make(map[string]interface{})
	for k, v := range event {
		values[k] = v
	}
	if data != nil {
		for k, v := range data {
			values[k] = v
		}
	}

	// Publish to stream
	streamKey := "orders:stream"
	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		Values: values,
	}).Result()

	if err != nil {
		log.Printf("[Redis Streams] Error publishing order event: %v", err)
		return err
	}

	log.Printf("[Redis Streams] Published order event: %s for order %d", eventType, orderID)
	return nil
}

// Example 2: Publish to Multiple Streams
func (p *RedisStreamProducer) PublishOrderToMultipleStreams(orderID int, eventType string) error {
	ctx := context.Background()

	event := map[string]interface{}{
		"event_type": eventType,
		"order_id":  orderID,
		"amount":    99.99,
		"customer":  "customer123",
		"timestamp": time.Now().Unix(),
	}

	// Use pipeline to publish to multiple streams
	pipe := p.client.Pipeline()

	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: "orders:stream",
		Values: event,
	})

	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: "notifications:stream",
		Values: event,
	})

	pipe.XAdd(ctx, &redis.XAddArgs{
		Stream: "analytics:stream",
		Values: event,
	})

	_, err := pipe.Exec(ctx)
	if err != nil {
		log.Printf("[Redis Streams] Error publishing to multiple streams: %v", err)
		return err
	}

	log.Printf("[Redis Streams] Published order %d to multiple streams", orderID)
	return nil
}

// Example 3: Publish with Custom ID
func (p *RedisStreamProducer) PublishWithCustomID(streamKey string, customID string, data map[string]interface{}) error {
	ctx := context.Background()

	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: streamKey,
		ID:     customID,
		Values: data,
	}).Result()

	if err != nil {
		log.Printf("[Redis Streams] Error publishing with custom ID: %v", err)
		return err
	}

	log.Printf("[Redis Streams] Published to stream %s with ID %s", streamKey, customID)
	return nil
}

// Example 4: Consumer Group - Create Group
func (p *RedisStreamProducer) CreateConsumerGroup(streamKey, groupName string) error {
	ctx := context.Background()

	// Try to create consumer group (may already exist)
	err := p.client.XGroupCreateMkStream(ctx, streamKey, groupName, "0").Err()
	if err != nil {
		log.Printf("[Redis Streams] Consumer group info: %v", err)
		// Group might already exist - this is OK
	}

	log.Printf("[Redis Streams] Created consumer group: %s", groupName)
	return nil
}

// Example 5: Pending Entries
func (p *RedisStreamProducer) GetPendingEntries(streamKey, groupName string) error {
	ctx := context.Background()

	// Get pending entries info
	pending, err := p.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: streamKey,
		Group:  groupName,
		Start:  "-",
		End:    "+",
		Count:  10,
	}).Result()

	if err != nil {
		log.Printf("[Redis Streams] Error getting pending entries: %v", err)
		return err
	}

	log.Printf("[Redis Streams] Pending entries: %d", len(pending))
	for _, p := range pending {
		log.Printf("  - ID: %s, Deliveries: %d", p.ID, p.Delivered)
	}

	return nil
}

// ============================================
// STREAMS FOR DIFFERENT USE CASES
// ============================================

// User Activity Stream
func (p *RedisStreamProducer) PublishUserActivity(userID int, activityType string, metadata map[string]interface{}) error {
	ctx := context.Background()

	activity := map[string]interface{}{
		"user_id":     userID,
		"activity":    activityType,
		"timestamp":   time.Now().Unix(),
		"metadata":    metadata,
	}

	if metadata != nil {
		for k, v := range metadata {
			activity[k] = v
		}
	}

	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "user:activities",
		Values: activity,
	}).Result()

	log.Printf("[Redis Streams] Published user activity: %s for user %d", activityType, userID)
	return err
}

// Product View Stream
func (p *RedisStreamProducer) PublishProductView(productID int, userID int, referrer string) error {
	ctx := context.Background()

	view := map[string]interface{}{
		"product_id": productID,
		"user_id":    userID,
		"referrer":   referrer,
		"timestamp":  time.Now().Unix(),
	}

	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "product:views",
		Values: view,
	}).Result()

	log.Printf("[Redis Streams] Published product view: product %d viewed by user %d", productID, userID)
	return err
}

// Cart Events Stream
func (p *RedisStreamProducer) PublishCartEvent(userID int, productID int, action string, quantity int) error {
	ctx := context.Background()

	cart := map[string]interface{}{
		"user_id":    userID,
		"product_id": productID,
		"action":     action, // add, remove, update
		"quantity":   quantity,
		"timestamp":  time.Now().Unix(),
	}

	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "cart:events",
		Values: cart,
	}).Result()

	log.Printf("[Redis Streams] Published cart event: %s for user %d", action, userID)
	return err
}

// Payment Events Stream
func (p *RedisStreamProducer) PublishPaymentEvent(paymentID int, orderID int, status string, amount float64) error {
	ctx := context.Background()

	payment := map[string]interface{}{
		"payment_id": paymentID,
		"order_id":   orderID,
		"status":     status,
		"amount":     amount,
		"timestamp":  time.Now().Unix(),
	}

	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "payment:events",
		Values: payment,
	}).Result()

	log.Printf("[Redis Streams] Published payment event: %s for order %d", status, orderID)
	return err
}

// Notification Stream
func (p *RedisStreamProducer) PublishNotification(userID int, notificationType string, title string, body string) error {
	ctx := context.Background()

	notification := map[string]interface{}{
		"user_id":         userID,
		"notification_type": notificationType,
		"title":           title,
		"body":            body,
		"timestamp":       time.Now().Unix(),
	}

	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "notifications:stream",
		Values: notification,
	}).Result()

	log.Printf("[Redis Streams] Published notification to user %d", userID)
	return err
}

// Analytics Events Stream
func (p *RedisStreamProducer) PublishAnalyticsEvent(eventType string, data map[string]interface{}) error {
	ctx := context.Background()

	event := map[string]interface{}{
		"event_type": eventType,
		"timestamp":  time.Now().Unix(),
	}

	if data != nil {
		for k, v := range data {
			event[k] = v
		}
	}

	_, err := p.client.XAdd(ctx, &redis.XAddArgs{
		Stream: "analytics:events",
		Values: event,
	}).Result()

	log.Printf("[Redis Streams] Published analytics event: %s", eventType)
	return err
}

// ============================================
// ADVANCED EXAMPLES
// ============================================

// Example: Trim Stream (Limit size)
func (p *RedisStreamProducer) TrimStream(streamKey string, maxLength int64) error {
	ctx := context.Background()

	// Keep only last 1000 entries
	err := p.client.XTrim(ctx, streamKey, maxLength, true).Err()
	if err != nil {
		log.Printf("[Redis Streams] Error trimming stream: %v", err)
		return err
	}

	log.Printf("[Redis Streams] Trimmed stream %s to %d entries", streamKey, maxLength)
	return nil
}

// Example: Read Stream Range
func (p *RedisStreamProducer) ReadStreamRange(streamKey string, start string, end string, count int64) ([]redis.XMessage, error) {
	ctx := context.Background()

	messages, err := p.client.XRange(ctx, streamKey, start, end, count).Result()
	if err != nil {
		log.Printf("[Redis Streams] Error reading stream range: %v", err)
		return nil, err
	}

	log.Printf("[Redis Streams] Read %d messages from stream %s", len(messages), streamKey)
	return messages, nil
}

// Example: Get Stream Info
func (p *RedisStreamProducer) GetStreamInfo(streamKey string) (map[string]interface{}, error) {
	ctx := context.Background()

	info, err := p.client.XInfoStream(ctx, streamKey).Result()
	if err != nil {
		log.Printf("[Redis Streams] Error getting stream info: %v", err)
		return nil, err
	}

	return info, nil
}

// ============================================
// DEMO RUNNER
// ============================================

func main() {
	fmt.Println("=== Redis Streams Producer Examples ===")

	producer := NewRedisStreamProducer()
	defer producer.Close()

	ctx := context.Background()

	// Test connection
	err := producer.client.Ping(ctx).Err()
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	fmt.Println("Connected to Redis")

	// Example 1: Basic Order Event
	fmt.Println("\n--- Example 1: Basic Order Event ---")
	producer.PublishOrderEvent(1001, "order_created", map[string]interface{}{
		"amount":   99.99,
		"customer": "John Doe",
	})

	// Example 2: Multiple Streams
	fmt.Println("\n--- Example 2: Multiple Streams ---")
	producer.PublishOrderToMultipleStreams(1002, "order_paid")

	// Example 3: User Activity
	fmt.Println("\n--- Example 3: User Activity ---")
	producer.PublishUserActivity(1, "login", map[string]interface{}{
		"ip":   "192.168.1.1",
		"agent": "Mozilla/5.0",
	})

	// Example 4: Product View
	fmt.Println("\n--- Example 4: Product View ---")
	producer.PublishProductView(123, 1, "homepage")

	// Example 5: Cart Event
	fmt.Println("\n--- Example 5: Cart Event ---")
	producer.PublishCartEvent(1, 123, "add", 2)

	// Example 6: Payment Event
	fmt.Println("\n--- Example 6: Payment Event ---")
	producer.PublishPaymentEvent(5001, 1001, "completed", 99.99)

	// Example 7: Notification
	fmt.Println("\n--- Example 7: Notification ---")
	producer.PublishNotification(1, "order_shipped", "Order Shipped", "Your order is on its way!")

	// Example 8: Analytics Event
	fmt.Println("\n--- Example 8: Analytics Event ---")
	producer.PublishAnalyticsEvent("page_view", map[string]interface{}{
		"page":  "/products",
		"user":  1,
	})

	// Example 9: Custom ID
	fmt.Println("\n--- Example 9: Custom ID ---")
	producer.PublishWithCustomID("custom:stream", "1000000000-0", map[string]interface{}{
		"event": "custom_event",
		"data":  "test",
	})

	// Example 10: Consumer Group
	fmt.Println("\n--- Example 10: Consumer Group ---")
	producer.CreateConsumerGroup("orders:stream", "order-processors")

	// Example 11: Read Stream
	fmt.Println("\n--- Example 11: Read Stream Range ---")
	messages, _ := producer.ReadStreamRange("orders:stream", "-", "+", 10)
	fmt.Printf("Read %d messages\n", len(messages))

	// Example 12: Stream Info
	fmt.Println("\n--- Example 12: Stream Info ---")
	info, _ := producer.GetStreamInfo("orders:stream")
	if info != nil {
		fmt.Printf("Stream length: %v\n", info["length"])
	}

	// Example 13: Trim Stream
	fmt.Println("\n--- Example 13: Trim Stream ---")
	producer.TrimStream("orders:stream", 1000)

	fmt.Println("\n=== All Redis Streams examples completed ===")
}
