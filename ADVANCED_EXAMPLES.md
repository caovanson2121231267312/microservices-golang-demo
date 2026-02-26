# E-Commerce Microservices Platform - Advanced Examples

## Table of Contents
1. [gRPC Services](#grpc-services)
2. [Redis Streams](#redis-streams)
3. [Kafka Streams](#kafka-streams)
4. [Architecture Diagrams](#architecture-diagrams)

---

## gRPC Services

### 1. Protocol Buffer Definitions

The project includes comprehensive proto definitions in `proto/ecommerce.proto`:

```protobuf
// Key services defined:
service UserService {
    rpc CreateUser (CreateUserRequest) returns (User);
    rpc GetUser (GetUserRequest) returns (User);
    rpc ListUsers (ListUsersRequest) returns (ListUsersResponse);
    rpc StreamUserUpdates (google.protobuf.Empty) returns (stream UserEvent);
    rpc CreateUsersStream (stream CreateUserRequest) returns (CreateUsersStreamResponse);
    rpc ManageUsersStream (stream UserStreamRequest) returns (stream UserStreamResponse);
}

service ProductService {
    rpc CreateProduct (CreateProductRequest) returns (Product);
    rpc GetProduct (GetProductRequest) returns (Product);
    rpc UpdateInventory (UpdateInventoryRequest) returns (InventoryResponse);
    rpc ReserveInventory (ReserveInventoryRequest) returns (ReserveInventoryResponse);
    rpc StreamProductUpdates (ProductFilter) returns (stream ProductEvent);
}
```

### 2. gRPC Communication Patterns

#### 2.1 Simple RPC
```go
// Client call
resp, err := client.CreateUser(ctx, &ecommerce.CreateUserRequest{
    Email:    "john@example.com",
    Password: "password123",
    Name:     "John Doe",
})
```

#### 2.2 Server Streaming (One-to-Many)
```go
// Server sends multiple updates to client
stream, err := client.StreamUserUpdates(ctx, &emptypb.Empty{})
for {
    event, err := stream.Recv()
    if err != nil {
        break
    }
    fmt.Printf("Received: %v\n", event.User)
}
```

#### 2.3 Client Streaming (Many-to-One)
```go
// Client sends multiple requests, server responds once
stream, err := client.CreateUsersStream(ctx)
users := []User{{Email: "a@test.com"}, {Email: "b@test.com"}}
for _, u := range users {
    stream.Send(&CreateUserRequest{Email: u.Email})
}
resp, err := stream.CloseAndRecv()
```

#### 2.4 Bidirectional Streaming
```go
// Both client and server send messages independently
stream, err := client.ManageUsersStream(ctx)

// Send
stream.Send(&UserStreamRequest{
    Request: &UserStreamRequest_Create{
        Create: &CreateUserRequest{Email: "test@example.com"},
    },
})

// Receive
resp, err := stream.Recv()
```

### 3. Running gRPC Services

```bash
# Start gRPC User Service (port 50051)
cd grpc-services
go run cmd/user_server/main.go

# Start gRPC Product Service (port 50052)
go run cmd/product_server/main.go

# Run gRPC Client examples
go run cmd/client/main.go
```

---

## Redis Streams

### 1. What are Redis Streams?

Redis Streams là một cấu trúc dữ liệu mới trong Redis 5.0+, cung cấp:
- **Append-only log**: Giống Kafka nhưng trong Redis
- **Consumer Groups**: Phân chia công việc cho nhiều consumers
- **Message IDs**: Tự động hoặc custom
- **Blocking reads**: Chờ messages mới
- **TTL support**: Auto-expire messages
- **Lightweight**: Không cần Kafka broker riêng

### 2. Redis Streams Producer Examples

#### 2.1 Basic Stream Publishing
```go
producer := NewRedisStreamProducer()
defer producer.Close()

// Publish to stream
producer.PublishOrderEvent(1001, "order_created", map[string]interface{}{
    "amount":   99.99,
    "customer": "John Doe",
})
```

#### 2.2 Publish to Multiple Streams (Fan-out)
```go
// Publish to orders, notifications, analytics simultaneously
pipe := client.Pipeline()
pipe.XAdd(ctx, &redis.XAddArgs{Stream: "orders:stream", Values: event})
pipe.XAdd(ctx, &redis.XAddArgs{Stream: "notifications:stream", Values: event})
pipe.XAdd(ctx, &redis.XAddArgs{Stream: "analytics:stream", Values: event})
pipe.Exec(ctx)
```

#### 2.3 Consumer Groups
```go
// Create consumer group for load balancing
client.XGroupCreateMkStream(ctx, streamKey, "order-processors", "0")

// Read with consumer group
streams, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
    Group:    "order-processors",
    Consumer: "consumer-1",
    Streams:  []string{streamKey, ">"},
    Block:    5 * time.Second,
}).Result()
```

### 3. Redis Streams Use Cases in This Project

#### 3.1 User Activity Tracking
```go
// Track user login, page views, clicks
XADD user:activities "*" user_id 1 activity login ip "192.168.1.1"
XADD product:views "*" product_id 123 user_id 1 referrer "homepage"
XADD cart:events "*" user_id 1 product_id 123 action "add" quantity 2
```

#### 3.2 Real-time Notifications
```go
// Queue notifications
XADD notifications:stream "*" user_id 1 type "order_shipped" title "Order Shipped"
```

#### 3.3 Analytics Events
```go
// Stream analytics data
XADD analytics:events "*" event_type "page_view" user_id 1 page "/products"
```

### 4. Running Redis Streams Examples

```bash
# Start producer
cd redis-streams
go run cmd/producer/main.go

# Start consumer (in another terminal)
go run cmd/consumer/main.go
```

---

## Kafka Streams

### 1. Kafka vs Redis Streams

| Feature | Kafka | Redis Streams |
|---------|------|--------------|
| Persistence | ✅ Forever (with retention) | ✅ Optional |
| Replication | ✅ Built-in | ❌ No |
| Scalability | ✅ Millions msg/sec | ✅ Thousands msg/sec |
| Complexity | High (brokers needed) | Low (in Redis) |
| Use Case | Event sourcing, audit log | Real-time, caching |

### 2. Kafka Producer Examples

#### 2.1 Order Events
```go
producer.PublishOrderEvent(OrderEvent{
    EventType: "order_created",
    OrderID:   1001,
    UserID:    1,
    Amount:    199.99,
    Status:    "pending",
})
```

#### 2.2 User Activity Stream (High Volume)
```go
// Use async for high throughput
writer := &kafka.Writer{
    Topic:    "clickstream-events",
    Async:    true,  // Non-blocking
    Balancer: &kafka.Hash{},
}
```

#### 2.3 Multi-Topic Publishing (Fan-out)
```go
// One event -> Multiple topics
producer.PublishToMultipleTopics(orderEvent, []string{
    "order-events",
    "notification-events",
    "analytics-events",
})
```

#### 2.4 Exactly-Once Semantics
```go
writer := &kafka.Writer{
    Topic:    "order-events",
    // Use transactions for exactly-once
}
```

### 3. Kafka Consumer Examples

#### 3.1 Basic Consumer
```go
reader := kafka.NewReader(kafka.ReaderConfig{
    Brokers:  []string{"localhost:9092"},
    Topic:    "order-events",
    GroupID:  "order-processor",
})

for {
    msg, err := reader.ReadMessage(ctx)
    // Process message
}
```

#### 3.2 Manual Commit
```go
// For at-least-once delivery
msg, err := reader.FetchMessage(ctx)
processMessage(msg)
reader.CommitMessages(ctx, msg)  // Manual commit
```

#### 3.3 Batch Processing
```go
// Process multiple messages at once
batch := make([]kafka.Message, 0, batchSize)
for {
    msg, _ := reader.FetchMessage(ctx)
    batch = append(batch, msg)
    if len(batch) >= batchSize {
        processBatch(batch)
        reader.CommitMessages(ctx, batch)
        batch = batch[:0]
    }
}
```

#### 3.4 Graceful Shutdown
```go
ctx, cancel := context.WithCancel(context.Background())
go func() {
    <-sigChan
    cancel()  // Signal to stop
}()

for {
    select {
    case <-ctx.Done():
        return
    default:
        msg, _ := reader.FetchMessage(ctx)
        processMessage(msg)
        reader.CommitMessages(ctx, msg)
    }
}
```

#### 3.5 Dead Letter Queue
```go
// Send failed messages to DLQ
if processMessage(msg) != nil {
    dlqWriter.WriteMessages(ctx, msg)
}
```

### 4. Kafka Topics Structure

```
order-events           - Order lifecycle
├── order_created
├── order_paid
├── order_shipped
├── order_delivered
└── order_cancelled

payment-events         - Payment processing
├── payment_initiated
├── payment_completed
├── payment_failed
└── payment_refunded

user-activity         - User behavior
├── page_view
├── click
├── add_to_cart
├── remove_from_cart
└── checkout

product-events         - Product updates
├── product_created
├── product_updated
├── product_out_of_stock
└── product_price_change

notification-events    - Notifications
├── order_confirmation
├── order_shipped
├── payment_success
└── payment_failed

inventory-events       - Inventory
├── inventory_restocked
├── inventory_sold
├── inventory_damaged
└── inventory_returned
```

### 5. Running Kafka Examples

```bash
# Start Kafka producer examples
cd kafka-examples
go run cmd/producer/main.go

# Start Kafka consumer examples
go run cmd/consumer/main.go
```

---

## Architecture Diagrams

### 1. gRPC Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                     gRPC Communication Flow                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  ┌─────────┐         ┌─────────────┐         ┌─────────┐     │
│  │  Client │────────▶│  gRPC Server │◀────────│  Client │     │
│  └─────────┘         └─────────────┘         └─────────┘     │
│                           │                                     │
│         ┌─────────────────┼─────────────────┐                 │
│         │                 │                 │                   │
│         ▼                 ▼                 ▼                   │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐         │
│  │ Simple RPC  │   │Server Stream│   │Client Stream│         │
│  │             │   │             │   │             │         │
│  │ Request───▶│   │ ◀──────     │   │ ────────▶   │         │
│  │ Response◀──│   │     │       │   │      │       │         │
│  └─────────────┘   └─────────────┘   └─────────────┘         │
│                                                                  │
│              ┌─────────────────────────────────┐               │
│              │   Bidirectional Streaming       │               │
│              │                                 │               │
│              │   Client ──────────────▶ Server │               │
│              │   ◀─────────────── Server      │               │
│              └─────────────────────────────────┘               │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

### 2. Redis Streams Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Redis Streams Architecture                     │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  PRODUCER                                                      │
│       │                                                         │
│       │ XADD                                                   │
│       ▼                                                         │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │              REDIS STREAM                               │    │
│  │  ┌──────────────────────────────────────────────────┐  │    │
│  │  │ messages:                                        │  │    │
│  │  │ 1523-0 {event: order_created, amount: 99}       │  │    │
│  │  │ 1523-1 {event: order_paid, amount: 99}          │  │    │
│  │  │ 1523-2 {event: order_shipped, amount: 99}      │  │    │
│  │  └──────────────────────────────────────────────────┘  │    │
│  └─────────────────────────────────────────────────────────┘    │
│       │                                                         │
│       │ XREADGROUP (Consumer Group)                            │
│       ▼                                                         │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐          │
│  │ consumer-1  │   │ consumer-2  │   │ consumer-3  │          │
│  │ (orders)    │   │ (notif)     │   │ (analytics) │          │
│  └─────────────┘   └─────────────┘   └─────────────┘          │
│       │                  │                  │                   │
│       └──────────────────┴──────────────────┘                   │
│                          │                                     │
│                          ▼                                     │
│                   PROCESS & ACK                                │
│                   XACK stream consumer-id message-id            │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

### 3. Kafka Streams Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                    Kafka Streams Architecture                     │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  PRODUCER                                                      │
│       │                                                         │
│       │                                                        │
│       ▼                                                        │
│  ┌─────────────────────────────────────────────────────────┐    │
│  │              KAFKA BROKER                               │    │
│  │                                                          │    │
│  │  ┌─────────────────────────────────────────────────┐   │    │
│  │  │ Topic: order-events        Partition: 0          │   │    │
│  │  │ P0: [msg1, msg2, msg3, msg4, msg5, ...]         │   │    │
│  │  └─────────────────────────────────────────────────┘   │    │
│  │  ┌─────────────────────────────────────────────────┐   │    │
│  │  │ Topic: order-events        Partition: 1          │   │    │
│  │  │ P1: [msg1, msg2, msg3, msg4, msg5, ...]         │   │    │
│  │  └─────────────────────────────────────────────────┘   │    │
│  │  ┌─────────────────────────────────────────────────┐   │    │
│  │  │ Topic: order-events        Partition: 2          │   │    │
│  │  │ P2: [msg1, msg2, msg3, msg4, msg5, ...]         │   │    │
│  │  └─────────────────────────────────────────────────┘   │    │
│  └─────────────────────────────────────────────────────────┘    │
│       │                                                         │
│       │                                                        │
│       ▼                                                        │
│  ┌─────────────┐   ┌─────────────┐   ┌─────────────┐          │
│  │ Consumer    │   │ Consumer    │   │ Consumer    │          │
│  │ Group A    │   │ Group B    │   │ Group C    │          │
│  │             │   │             │   │             │          │
│  │ consumer-1 │   │ consumer-1 │   │ consumer-1 │          │
│  │ consumer-2 │   │ consumer-2 │   │             │          │
│  └─────────────┘   └─────────────┘   └─────────────┘          │
│                                                                  │
│  Processing:                                                   │
│  1. FetchMessage()                                            │
│  2. Process message                                           │
│  3. CommitMessages() - offset committed to Kafka              │
│                                                                  │
└──────────────────────────────────────────────────────────────────┘
```

### 4. Combined Architecture

```
┌──────────────────────────────────────────────────────────────────────────┐
│                    COMPLETE MICROSERVICES ARCHITECTURE                    │
├──────────────────────────────────────────────────────────────────────────┤
│                                                                           │
│                            CLIENTS                                        │
│                     (Web, Mobile, API)                                    │
│                                  │                                        │
│                                  ▼                                        │
│  ┌─────────────────────────────────────────────────────────────────┐     │
│  │                     API GATEWAY (:8080)                         │     │
│  │         (JWT Auth, Rate Limit, Circuit Breaker)                 │     │
│  └─────────────────────────────┬───────────────────────────────────┘     │
│                                │                                          │
│        ┌───────────────────────┼───────────────────────┐                 │
│        │                       │                       │                     │
│        ▼                       ▼                       ▼                   │
│  ┌───────────┐          ┌───────────┐          ┌───────────┐           │
│  │ REST API  │          │   gRPC    │          │ WebSocket │           │
│  │ Services  │          │ Services  │          │ Service   │           │
│  │           │          │           │          │           │           │
│  │ • User    │          │ • User    │          │ • Real-   │           │
│  │ • Product │          │ • Product │          │   time    │           │
│  │ • Order   │          │ • Order   │          │ updates   │           │
│  │ • Payment │          │ • Payment │          │           │           │
│  └─────┬─────┘          └─────┬─────┘          └─────┬─────┘           │
│        │                      │                      │                    │
│        └──────────────────────┼──────────────────────┘                    │
│                               │                                           │
│                               ▼                                           │
│  ┌─────────────────────────────────────────────────────────────────┐     │
│  │                    MESSAGE BROKERS                               │     │
│  │                                                                  │     │
│  │  ┌─────────────────┐        ┌─────────────────┐                │     │
│  │  │   KAFKA         │        │  REDIS STREAMS │                │     │
│  │  │                  │        │                 │                │     │
│  │  │ • order-events   │        │ • user:activity│                │     │
│  │  │ • payment-events│        │ • product:views│                │     │
│  │  │ • product-events│        │ • notifications│                │     │
│  │  │ • analytics     │        │ • cart:events  │                │     │
│  │  │                  │        │                 │                │     │
│  │  │ High volume,    │        │ Low latency,    │                │     │
│  │  │ persistent      │        │ real-time       │                │     │
│  │  └────────┬────────┘        └────────┬────────┘                │     │
│  │           │                         │                          │     │
│  └───────────┼─────────────────────────┼──────────────────────────┘     │
│              │                         │                                 │
│              ▼                         ▼                                 │
│  ┌─────────────────────────┐   ┌─────────────────────────┐             │
│  │  KAFKA CONSUMERS        │   │ REDIS CONSUMERS         │             │
│  │                         │   │                         │             │
│  │ • Order Service        │   │ • Notification Svc     │             │
│  │ • Analytics Service   │   │ • Real-time Analytics  │             │
│  │ • Notification Svc    │   │ • User Tracking        │             │
│  └─────────────────────────┘   └─────────────────────────┘             │
│                                                                            │
└────────────────────────────────────────────────────────────────────────────┘
```

---

## Quick Start

```bash
# Start all services
docker-compose up -d

# Check services
docker-compose ps

# View logs
docker-compose logs -f

# Access services:
# - API Gateway: http://localhost:8080
# - gRPC User Service: localhost:50051
# - gRPC Product Service: localhost:50052
# - Kafka UI: http://localhost:8089
# - Redis Commander: http://localhost:8088
# - Grafana: http://localhost:3000
```

---

## Technology Comparison

| Feature | REST API | gRPC | Kafka | Redis Streams |
|---------|----------|------|-------|---------------|
| **Protocol** | HTTP/1.1 | HTTP/2 | TCP | TCP |
| **Format** | JSON | Protobuf | Any | Any |
| **Sync/Async** | Sync | Sync/Async | Async | Async |
| **Streaming** | Limited | ✅ Native | ✅ Native | ✅ Native |
| **Latency** | High | Low | Medium | Very Low |
| **Use Case** | CRUD, Public API | Inter-service | Event sourcing | Real-time |

---

## Interview Talking Points

### gRPC
- **Protocol Buffers**: Binary serialization, smaller payload
- **HTTP/2**: Multiplexing, header compression
- **Streaming**: Server, Client, Bi-directional
- **Code Generation**: Auto-generate clients/servers

### Kafka
- **Log-based**: Durable, replayable
- **Partitions**: Horizontal scaling
- **Consumer Groups**: Load balancing
- **Exactly-once**: Transaction support
- **Retention**: Configurable storage

### Redis Streams
- **Lightweight**: No external broker
- **Consumer Groups**: Like Kafka
- **Blocking reads**: Pub/sub + persistence
- **Low latency**: In-memory
- **Use cases**: Real-time, caching, simple event handling

---

## License

MIT License
