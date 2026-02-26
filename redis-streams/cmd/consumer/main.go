package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/go-redis/redis/v8"
)

// ============================================
// REDIS STREAMS CONSUMER EXAMPLES
// ============================================

type RedisStreamConsumer struct {
	client      *redis.Client
	groupName   string
	consumerName string
}

func NewRedisStreamConsumer(groupName, consumerName string) *RedisStreamConsumer {
	client := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
	})

	return &RedisStreamConsumer{
		client:       client,
		groupName:    groupName,
		consumerName: consumerName,
	}
}

func (c *RedisStreamConsumer) Close() error {
	return c.client.Close()
}

// ============================================
// EXAMPLE 1: Basic Consumer - Read All Messages
// ============================================

func (c *RedisStreamConsumer) BasicConsume(streamKey string) error {
	ctx := context.Background()

	fmt.Printf("[Consumer] Starting basic consume from stream: %s\n", streamKey)

	// Read new messages
	for {
		streams, err := c.client.XRead(ctx, &redis.XReadArgs{
			Streams: []string{streamKey, "0"},
			Count:   1,
			Block:   5 * time.Second,
		}).Result()

		if err == redis.Nil {
			continue // No new messages
		}
		if err != nil {
			log.Printf("[Consumer] Error reading stream: %v", err)
			return err
		}

		for _, stream := range streams {
			for _, message := range stream.Messages {
				fmt.Printf("[Consumer] Received: ID=%s, ", message.ID)
				for k, v := range message.Values {
					fmt.Printf("%s=%v ", k, v)
				}
				fmt.Println()

				// Process message (here we just print)
				// ...

				// Acknowledge message
				c.client.XAck(ctx, streamKey, c.groupName, message.ID)
			}
		}
	}
}

// ============================================
// EXAMPLE 2: Consumer Group - Fair Distribution
// ============================================

func (c *RedisStreamConsumer) ConsumerGroupConsume(streamKey string) error {
	ctx := context.Background()

	// Create consumer group if not exists
	err := c.client.XGroupCreateMkStream(ctx, streamKey, c.groupName, "0").Err()
	if err != nil {
		log.Printf("[Consumer] Group may already exist: %v", err)
	}

	fmt.Printf("[Consumer] Starting consumer group consume: stream=%s, group=%s, consumer=%s\n",
		streamKey, c.groupName, c.consumerName)

	for {
		// Read using consumer group
		streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.groupName,
			Consumer: c.consumerName,
			Streams:  []string{streamKey, ">"},
			Count:    1,
			Block:    5 * time.Second,
		}).Result()

		if err == redis.Nil {
			continue
		}
		if err != nil {
			log.Printf("[Consumer] Error: %v", err)
			return err
		}

		for _, stream := range streams {
			for _, message := range stream.Messages {
				fmt.Printf("[Consumer %s] Processing: ID=%s\n", c.consumerName, message.ID)

				// Process message
				processMessage(message)

				// Acknowledge
				c.client.XAck(ctx, streamKey, c.groupName, message.ID)
			}
		}
	}
}

// ============================================
// EXAMPLE 3: Multiple Consumers (Load Balancing)
// ============================================

func (c *RedisStreamConsumer) StartMultipleConsumers(streamKey string, numConsumers int) {
	var wg sync.WaitGroup

	for i := 0; i < numConsumers; i++ {
		wg.Add(1)
		consumerName := fmt.Sprintf("consumer-%d", i)

		go func(name string) {
			defer wg.Done()
			consumer := NewRedisStreamConsumer(c.groupName, name)
			defer consumer.Close()

			// Create group
			ctx := context.Background()
			consumer.client.XGroupCreateMkStream(ctx, streamKey, c.groupName, "0").Err()

			for {
				streams, err := consumer.client.XReadGroup(ctx, &redis.XReadGroupArgs{
					Group:    c.groupName,
					Consumer: name,
					Streams:  []string{streamKey, ">"},
					Count:    1,
					Block:    3 * time.Second,
				}).Result()

				if err == redis.Nil {
					continue
				}
				if err != nil {
					log.Printf("[%s] Error: %v", name, err)
					return
				}

				for _, stream := range streams {
					for _, message := range stream.Messages {
						fmt.Printf("[%s] Processing: %s\n", name, message.ID)

						// Process
						processMessage(message)

						// Acknowledge
						consumer.client.XAck(ctx, streamKey, c.groupName, message.ID)
					}
				}
			}
		}(consumerName)
	}

	wg.Wait()
}

// ============================================
// EXAMPLE 4: Pending Messages Check
// ============================================

func (c *RedisStreamConsumer) CheckPendingMessages(streamKey string) error {
	ctx := context.Background()

	// Get pending messages
	pending, err := c.client.XPendingExt(ctx, &redis.XPendingExtArgs{
		Stream: streamKey,
		Group:  c.groupName,
		Start:  "-",
		End:    "+",
		Count:  10,
	}).Result()

	if err != nil {
		return err
	}

	fmt.Printf("[Consumer] Pending messages: %d\n", len(pending))
	for _, p := range pending {
		fmt.Printf("  - ID: %s, Deliveries: %d, LastSeen: %s\n",
			p.ID, p.Delivered, time.Unix(p.LastSeen, 0).Format(time.RFC3339))
	}

	// Claim pending messages
	if len(pending) > 0 {
		// Claim first pending message
		claimed, err := c.client.XClaim(ctx, &redis.XClaimArgs{
			Stream:   streamKey,
			Group:    c.groupName,
			Consumer: c.consumerName,
			MinIdle:  1 * time.Hour,
			Messages: []string{pending[0].ID},
		}).Result()

		if err == nil {
			fmt.Printf("[Consumer] Claimed %d messages\n", len(claimed))
			for _, msg := range claimed {
				processMessage(msg)
				c.client.XAck(ctx, streamKey, c.groupName, msg.ID)
			}
		}
	}

	return nil
}

// ============================================
// EXAMPLE 5: Blocking Read with Timeout
// ============================================

func (c *RedisStreamConsumer) BlockingRead(streamKey string, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	fmt.Printf("[Consumer] Blocking read from %s (timeout: %v)\n", streamKey, timeout)

	streams, err := c.client.XRead(ctx, &redis.XReadArgs{
		Streams: []string{streamKey, "0"},
		Block:   timeout,
	}).Result()

	if err == context.DeadlineExceeded {
		fmt.Println("[Consumer] Timeout - no messages")
		return nil
	}
	if err != nil {
		return err
	}

	for _, stream := range streams {
		for _, message := range stream.Messages {
			fmt.Printf("[Consumer] Received: %s\n", message.ID)
			processMessage(message)
		}
	}

	return nil
}

// ============================================
// EXAMPLE 6: Deleting Messages
// ============================================

func (c *RedisStreamConsumer) DeleteMessage(streamKey, messageID string) error {
	ctx := context.Background()

	deleted, err := c.client.XDel(ctx, streamKey, messageID).Result()
	if err != nil {
		return err
	}

	fmt.Printf("[Consumer] Deleted %d messages\n", deleted)
	return nil
}

// ============================================
// EXAMPLE 7: Stream Length
// ============================================

func (c *RedisStreamConsumer) GetStreamLength(streamKey string) (int64, error) {
	ctx := context.Background()

	length, err := c.client.XLen(ctx, streamKey).Result()
	if err != nil {
		return 0, err
	}

	fmt.Printf("[Consumer] Stream %s length: %d\n", streamKey, length)
	return length, nil
}

// ============================================
// EXAMPLE 8: Consumer Info
// ============================================

func (c *RedisStreamConsumer) GetConsumerInfo(streamKey string) error {
	ctx := context.Background()

	info, err := c.client.XInfoConsumers(ctx, streamKey, c.groupName).Result()
	if err != nil {
		return err
	}

	fmt.Printf("[Consumer] Consumers in group %s:\n", c.groupName)
	for _, consumer := range info {
		fmt.Printf("  - Name: %s, Pending: %d, Idle: %dms\n",
			consumer.Name, consumer.Pending, consumer.Idle)
	}

	return nil
}

// ============================================
// EXAMPLE 9: Auto-Claim
// ============================================

func (c *RedisStreamConsumer) AutoClaim(streamKey string, start string) error {
	ctx := context.Background()

	// Auto-claim messages that have been pending for more than 1 hour
	claimed, start, err := c.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   streamKey,
		Group:    c.groupName,
		Consumer: c.consumerName,
		MinIdle:  1 * time.Hour,
		Start:    start,
		Count:    10,
	}).Result()

	if err != nil {
		return err
	}

	fmt.Printf("[Consumer] Auto-claimed %d messages\n", len(claimed))
	for _, msg := range claimed {
		processMessage(msg)
		c.client.XAck(ctx, streamKey, c.groupName, msg.ID)
	}

	return nil
}

// ============================================
// EXAMPLE 10: Reverse Range Read
// ============================================

func (c *RedisStreamConsumer) ReadReverse(streamKey string, count int64) error {
	ctx := context.Background()

	// Read in reverse order
	messages, err := c.client.XRevRange(ctx, streamKey, "+", "-", count).Result()
	if err != nil {
		return err
	}

	fmt.Printf("[Consumer] Read %d messages in reverse:\n", len(messages))
	for _, msg := range messages {
		fmt.Printf("  - ID: %s\n", msg.ID)
	}

	return nil
}

// ============================================
// HELPER FUNCTIONS
// ============================================

func processMessage(msg redis.XMessage) {
	fmt.Printf("    Processing message %s: ", msg.ID)
	for k, v := range msg.Values {
		fmt.Printf("%s=%v ", k, v)
	}
	fmt.Println()

	// Here you would process the message based on its content
	// For example, if event_type is "order_created", process the order
}

// ============================================
// STREAM PROCESSORS
// ============================================

type StreamProcessor func(redis.XMessage)

// Order Processor
func OrderProcessor(msg redis.XMessage) {
	eventType, _ := msg.Values["event_type"].(string)
	orderID, _ := msg.Values["order_id"].(string)

	fmt.Printf("[OrderProcessor] Processing %s for order %s\n", eventType, orderID)

	switch eventType {
	case "order_created":
		fmt.Println("  -> Creating order in database...")
	case "order_paid":
		fmt.Println("  -> Updating order status to paid...")
	case "order_shipped":
		fmt.Println("  -> Updating order status to shipped...")
	case "order_cancelled":
		fmt.Println("  -> Cancelling order and releasing inventory...")
	}
}

// Notification Processor
func NotificationProcessor(msg redis.XMessage) {
	notifType, _ := msg.Values["notification_type"].(string)
	userID, _ := msg.Values["user_id"].(string)
	title, _ := msg.Values["title"].(string)

	fmt.Printf("[NotificationProcessor] Sending %s notification to user %s: %s\n",
		notifType, userID, title)

	// Send via appropriate channel (email, SMS, push, etc.)
}

// Analytics Processor
func AnalyticsProcessor(msg redis.XMessage) {
	eventType, _ := msg.Values["event_type"].(string)

	fmt.Printf("[AnalyticsProcessor] Recording event: %s\n", eventType)

	// Record to analytics database
}

// ============================================
// DEMO RUNNER
// ============================================

func main() {
	fmt.Println("=== Redis Streams Consumer Examples ===")

	ctx := context.Background()

	// Connect to Redis
	client := redis.NewClient(&redis.Options{
		Addr:     "localhost:6379",
		Password: "",
		DB:       0,
	})
	defer client.Close()

	// Test connection
	_, err := client.Ping(ctx).Result()
	if err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	fmt.Println("Connected to Redis")

	// Create a test stream with some messages
	fmt.Println("\n--- Creating test data ---")
	for i := 1; i <= 5; i++ {
		client.XAdd(ctx, &redis.XAddArgs{
			Stream: "orders:stream",
			Values: map[string]interface{}{
				"event_type": fmt.Sprintf("order_created_%d", i),
				"order_id":   fmt.Sprintf("ORD-%d", i),
				"amount":     99.99 * float64(i),
				"customer":   fmt.Sprintf("Customer %d", i),
			},
		})
	}

	// Create consumer group
	client.XGroupCreateMkStream(ctx, "orders:stream", "order-processors", "0").Err()

	consumer := NewRedisStreamConsumer("order-processors", "consumer-1")

	// Example 1: Basic consume
	fmt.Println("\n--- Example 1: Basic Consume ---")
	// consumer.BasicConsume("orders:stream")

	// Example 2: Consumer group consume
	fmt.Println("\n--- Example 2: Consumer Group Consume ---")
	// consumer.ConsumerGroupConsume("orders:stream")

	// Example 3: Pending messages
	fmt.Println("\n--- Example 3: Check Pending ---")
	consumer.CheckPendingMessages("orders:stream")

	// Example 4: Stream length
	fmt.Println("\n--- Example 4: Stream Length ---")
	consumer.GetStreamLength("orders:stream")

	// Example 5: Consumer info
	fmt.Println("\n--- Example 5: Consumer Info ---")
	consumer.GetConsumerInfo("orders:stream")

	// Example 6: Reverse read
	fmt.Println("\n--- Example 6: Reverse Read ---")
	consumer.ReadReverse("orders:stream", 3)

	// Example 7: Blocking read
	fmt.Println("\n--- Example 7: Blocking Read ---")
	consumer.BlockingRead("orders:stream", 2*time.Second)

	// Example 8: Auto-claim
	fmt.Println("\n--- Example 8: Auto-Claim ---")
	consumer.AutoClaim("orders:stream", "0")

	// Start graceful shutdown
	fmt.Println("\n--- Waiting for signals ---")
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("\n=== Consumer shutdown complete ===")
}
