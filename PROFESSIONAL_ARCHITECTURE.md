# E-Commerce Microservices Platform - Advanced Professional Version

## Table of Contents
1. [Architecture Overview](#architecture-overview)
2. [Microservices](#microservices)
3. [Advanced Patterns](#advanced-patterns)
4. [Infrastructure](#infrastructure)
5. [Getting Started](#getting-started)

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                           CLIENTS                                                  │
│                    (Web, Mobile, External APIs, IoT Devices)                                       │
└────────────────────────────────────────────────────────────────────────┬────────────────────────────┘
                                                                         │
                                                                         ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                    API GATEWAY (:8080)                                          │
│  ┌─────────────────┐  ┌──────────────┐  ┌─────────────┐  ┌──────────────┐  ┌──────────────┐   │
│  │ JWT Auth       │  │ Rate Limit  │  │ Circuit     │  │ Request     │  │ Service     │   │
│  │ Middleware     │  │ Middleware  │  │ Breaker     │  │ Transform   │  │ Discovery   │   │
│  └─────────────────┘  └──────────────┘  └─────────────┘  └──────────────┘  └──────────────┘   │
│                                              │                                                   │
│                                              │ Routes to appropriate services                      │
└──────────────────────────────────────────────┼──────────────────────────────────────────────────┘
                                               │
      ┌─────────────────────────────────────────┼─────────────────────────────────────────────────┐
      │                                         │                                                 │
      ▼                                         ▼                                                 ▼
┌──────────────────┐                ┌──────────────────┐                          ┌──────────────────┐
│   REST APIs       │                │    gRPC Services  │                          │  WebSocket       │
│                  │                │                    │                          │  Service         │
│ • User (:8081)   │                │ • User (:50051)   │                          │  (:8087)         │
│ • Product (:8082)│                │ • Product (:50052) │                          │                  │
│ • Order (:8083)  │                │                    │                          │  • Real-time     │
│ • Payment (:8084)│                │  • Streaming      │                          │  • Push          │
│ • Notif (:8085)  │                │  • Bidirectional  │                          │  • Presence     │
│ • Analytics(:8086)                └──────────────────┘                          └──────────────────┘
│ • Search (:8088) │
│ • Inventory(:8090)│
│ • Shipping(:8091)│
└────────┬─────────┘
         │
         │ EVENT-DRIVEN COMMUNICATION
         ▼
┌────────────────────────────────────────────────────────────────────────────────────────────────┐
│                                    MESSAGE BROKERS                                              │
│                                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────────────────────────┐   │
│  │                                    KAFKA CLUSTER                                     │   │
│  │  Topics:                                                                        │   │
│  │  ├── order-events           ├── payment-events      ├── inventory-events         │   │
│  │  ├── user-events           ├── notification-events  ├── shipping-events          │   │
│  │  ├── product-events        ├── analytics-events     └── search-events            │   │
│  │                                                                                 │   │
│  │  Features:                                                                       │   │
│  │  • Partitions for scalability    • Exactly-once semantics    • Log retention     │   │
│  │  • Consumer groups              • Rebalancing              • Compaction         │   │
│  └─────────────────────────────────────────────────────────────────────────────────────────┘   │
│                                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────────────────────────┐   │
│  │                                 REDIS STREAMS                                         │   │
│  │  Streams:                                                                       │   │
│  │  ├── user:activities        ├── cart:events           ├── notifications:stream   │   │
│  │  ├── product:views         └── clickstream:events                             │   │
│  │                                                                                 │   │
│  │  Features:                                                                       │   │
│  │  • Low latency          • Consumer groups         • Blocking reads            │   │
│  │  • In-memory            • Auto expiry            • Lightweight              │   │
│  └─────────────────────────────────────────────────────────────────────────────────────────┘   │
└───────────────────────────────────────────────┬─────────────────────────────────────────────┘
                                                │
        ┌────────────────────────────────────────┼────────────────────────────────────────┐
        │                                        │                                        │
        ▼                                        ▼                                        ▼
┌──────────────────────────────┐    ┌──────────────────────────────┐    ┌──────────────────────────────┐
│   CONSUMER SERVICES          │    │   INFRASTRUCTURE            │    │   DATA STORES              │
│                              │    │                              │    │                              │
│ • Saga Orchestrator          │    │ • Config Server (:8092)    │    │ • PostgreSQL (:5432)       │
│ • Event Processor           │    │ • Service Discovery(:8093)  │    │ • Redis (:6379)           │
│ • Analytics ETL            │    │ • Distributed Tracing        │    │ • Elasticsearch (:9200)   │
│ • Notification Worker       │    │ • Rate Limiter              │    │                            │
│ • Search Indexer           │    │ • Circuit Breaker           │    │                            │
└──────────────────────────────┘    └──────────────────────────────┘    └──────────────────────────────┘
```

---

## Microservices

### Core Services (Go)

| Service | Port | Technology | Description |
|---------|------|------------|-------------|
| **API Gateway** | 8080 | Go + Gin | Entry point, auth, routing |
| **User Service** | 8081 | Go + PostgreSQL | User management, auth |
| **Product Service** | 8082 | Go + PostgreSQL | Product catalog |
| **Order Service** | 8083 | Go + PostgreSQL | Order processing |
| **Notification Service** | 8085 | Go + Kafka | Email, SMS, Push |
| **Inventory Service** | 8090 | Go + Redis | Stock management |
| **Shipping Service** | 8091 | Go + PostgreSQL | Shipping logistics |

### NodeJS Services

| Service | Port | Technology | Description |
|---------|------|------------|-------------|
| **Payment Service** | 8084 | NodeJS + Express | Payment processing |
| **WebSocket Service** | 8087 | NodeJS + WS | Real-time updates |

### Python Services

| Service | Port | Technology | Description |
|---------|------|------------|-------------|
| **Analytics Service** | 8086 | Python + Flask | Business intelligence |
| **Search Service** | 8088 | Python + Flask | Full-text search |

### gRPC Services

| Service | Port | Protocol | Description |
|---------|------|----------|-------------|
| **User gRPC** | 50051 | Protobuf | High-performance user operations |
| **Product gRPC** | 50052 | Protobuf | High-performance product ops |

---

## Advanced Patterns

### 1. Event Sourcing

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                        EVENT SOURCING ARCHITECTURE                         │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  COMMAND                                                                       │
│     │                                                                  │
│     ▼                                                                  │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                  COMMAND HANDLER                                    │    │
│  │  • Validate command                                               │    │
│  │  • Generate events                                               │    │
│  └───────────────────────────────────────┬─────────────────────────┘    │
│                                          │                              │
│                                          ▼                              │
│  ┌─────────────────────────────────────────────────────────────────────┐    │
│  │                      EVENT STORE (Kafka)                          │    │
│  │                                                                       │    │
│  │  ┌─────────────────────────────────────────────────────────────┐   │    │
│  │  │ Events:                                                     │   │    │
│  │  │ {event_id: "evt-1", type: "ORDER_CREATED", data: {...}}  │   │    │
│  │  │ {event_id: "evt-2", type: "ITEM_ADDED", data: {...}}    │   │    │
│  │  │ {event_id: "evt-3", type: "PAYMENT_RECEIVED", data:...} │   │    │
│  │  └─────────────────────────────────────────────────────────────┘   │    │
│  └───────────────────────────────────────┬───────────────────────────┘    │
│                                          │                              │
│              ┌────────────────────────────┴───────────────────────────┐   │
│              │                                                      │   │
│              ▼                                                      ▼   │
│  ┌───────────────────────┐                       ┌──────────────────────┐ │
│  │    READ MODELS       │                       │   PROJECTIONS        │ │
│  │                      │                       │                      │ │
│  │ • Order Summary     │                       │ • Analytics Views   │ │
│  │ • User Dashboard     │                       │ • Notifications     │ │
│  │ • Inventory View     │                       │ • Search Index      │ │
│  └───────────────────────┘                       └──────────────────────┘ │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 2. CQRS (Command Query Responsibility Segregation)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                              CQRS PATTERN                                 │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│       COMMANDS (Write)                       QUERIES (Read)              │
│                                                                             │
│  ┌─────────────────┐                    ┌─────────────────────────┐      │
│  │ CreateOrder    │                    │ GetOrderDTO             │      │
│  │ UpdateOrder    │                    │ GetUserProfileDTO       │      │
│  │ CancelOrder    │                    │ GetProductListDTO       │      │
│  │ AddToCart     │                    │ GetDashboardDTO         │      │
│  └────────┬────────┘                    └───────────┬─────────────┘      │
│           │                                         │                   │
│           ▼                                         ▼                   │
│  ┌───────────────────────────────────────────────────────────────┐       │
│  │                    EVENT STORE                                │       │
│  │  (Append-only log of all changes)                          │       │
│  └───────────────────────────────────────────────────────────────┘       │
│           │                                                         │
│           │ Events applied                                          │
│           ▼                                                         │
│  ┌───────────────────────────────────────────────────────────────┐       │
│  │              MATERIALIZED VIEWS (Read Models)                │       │
│  │                                                               │       │
│  │  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐       │       │
│  │  │ Orders View  │  │ Users View  │  │Products View│       │       │
│  │  │ (optimized   │  │ (optimized  │  │ (optimized  │       │       │
│  │  │  for read)   │  │  for read)  │  │  for read)  │       │       │
│  │  └──────────────┘  └──────────────┘  └──────────────┘       │       │
│  └───────────────────────────────────────────────────────────────┘       │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 3. Saga Pattern

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         SAGA PATTERN - ORDER FLOW                          │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  START: Create Order                                                        │
│                                                                             │
│  ┌─────────────┐      ┌─────────────┐      ┌─────────────┐               │
│  │   Order    │      │  Inventory  │      │  Payment   │               │
│  │  Service   │      │  Service    │      │  Service   │               │
│  └──────┬──────┘      └──────┬──────┘      └──────┬──────┘               │
│         │                    │                    │                         │
│         │ 1. Reserve         │                    │                         │
│         │──────────────────▶│                    │                         │
│         │◀──────────────────│                    │                         │
│         │  (success/fail)   │                    │                         │
│         │                    │                    │                         │
│         │                    │  2. Process        │                         │
│         │───────────────────│───────────────────▶│                         │
│         │◀───────────────────│───────────────────│                         │
│         │                    │  (success/fail)   │                         │
│         │                    │                    │                         │
│         │                    │                    │ 3. Create               │
│         │                    │                    │───────────────▶          │
│         │                    │                    │◀───────────────          │
│         │                    │                    │                         │
│         │                    │                    │ 4. Notify               │
│         │                    │                    │───────────────▶          │
│         │                    │                    │                         │
│  ┌──────┴──────────────────────────────────────────────────────────┐     │
│  │              COMPENSATION (if any step fails)                     │     │
│  │                                                                   │     │
│  │  If Payment Fails:                                              │     │
│  │  • Release Inventory                                           │     │
│  │  • Cancel Order                                                │     │
│  │  • Send notification                                          │     │
│  └───────────────────────────────────────────────────────────────────┘     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 4. Outbox Pattern

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                          OUTBOX PATTERN                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  DATABASE TRANSACTION                         MESSAGE BROKER                │
│                                                                             │
│  ┌─────────────────────────────────┐    ┌─────────────────────────────┐    │
│  │  Orders Table                   │    │  Kafka/Redis Streams        │    │
│  │  ┌────────────────────────────┐ │    │                             │    │
│  │  │ INSERT INTO orders...     │ │    │                             │    │
│  │  └────────────────────────────┘ │    │                             │    │
│  │                                │    │                             │    │
│  │  Outbox Table                  │    │                             │    │
│  │  ┌────────────────────────────┐ │    │                             │    │
│  │  │ INSERT INTO outbox...    │ │    │                             │    │
│  │  │ event_type: ORDER_CREATED│ │    │                             │    │
│  │  │ payload: {...}            │ │────┼───▶ Published               │    │
│  │  │ status: PENDING          │ │    │                             │    │
│  │  └────────────────────────────┘ │    │                             │    │
│  └─────────────────────────────────┘    └─────────────────────────────┘    │
│                                                    │                     │
│                                                    ▼                     │
│  ┌─────────────────────────────────────────────────────────────────────┐     │
│  │              OUTBOX PROCESSOR (Background Job)                  │     │
│  │  1. Read pending messages from outbox                          │     │
│  │  2. Publish to Kafka                                          │     │
│  │  3. Mark as processed (or delete)                             │     │
│  └─────────────────────────────────────────────────────────────────────┘     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 5. Distributed Locking (Redis)

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                     DISTRIBUTED LOCKING                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Use Cases:                                                                │
│  • Prevent double booking                                                │
│  • Coordinate inventory updates                                           │
│  • Ensure single execution of background jobs                             │
│                                                                             │
│  Implementation:                                                          │
│                                                                             │
│  ┌──────────────┐      ┌──────────────┐      ┌──────────────┐            │
│  │ Service A   │      │    Redis    │      │ Service B   │            │
│  │              │      │              │      │              │            │
│  │ SET lock:1  │      │              │      │              │            │
│  │ NX EX 30s  │─────▶│              │──────│ Wait...       │            │
│  │ (acquired) │      │              │      │              │            │
│  │              │      │              │      │              │            │
│  │ DO WORK      │      │              │      │ GET lock:1    │            │
│  │              │      │              │─────▶│ NX EX 30s    │            │
│  │              │      │              │      │ (available)  │            │
│  │              │      │              │      │ (acquired)   │            │
│  │ DEL lock:1  │─────▶│              │      │              │            │
│  │ (released)  │      │              │      │ DO WORK      │            │
│  └──────────────┘      └──────────────┘      └──────────────┘            │
│                                                                             │
│  Key: lock:{resource}:{owner}                                            │
│  TTL: Automatic expiration                                                │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### 6. Circuit Breaker

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                         CIRCUIT BREAKER                                    │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  States:                                                                  │
│                                                                             │
│  ┌─────────┐     failure threshold     ┌─────────┐    recovery timeout   ┌───────────┐ │
│  │ CLOSED │ ──────────────────────▶  │  OPEN   │ ────────────────────▶  │HALF_OPEN │ │
│  │        │  (circuit working)       │         │  (timeout elapsed)     │           │ │
│  │ Normal │                          │ Requests                    │ Test      │ │
│  │ calls  │                          │ fail   │                      │ requests │ │
│  └────────┘                          └────────┘                       └───────────┘ │
│       ▲                                  │                                   │       │
│       │                                  │ success                          │       │
│       └──────────────────────────────────┴───────────────────────────────────┘       │
│                                                                             │
│  Configuration:                                                           │
│  • Failure Threshold: 5 failures                                          │
│  • Recovery Timeout: 30 seconds                                          │
│  • Half-Open Max Calls: 3                                                 │
│                                                                             │
│  Implementation:                                                          │
│                                                                             │
│  func (cb *CircuitBreaker) Execute(fn func() error) error {               │
│      if cb.State == StateOpen {                                           │
│          if time.Since(cb.LastFailure) > cb.Timeout {                     │
│              cb.State = StateHalfOpen                                     │
│          } else {                                                         │
│              return fmt.Errorf("circuit breaker is OPEN")                 │
│          }                                                                │
│      }                                                                    │
│                                                                             │
│      err := fn()                                                          │
│      if err != nil {                                                      │
│          cb.recordFailure()                                               │
│      } else {                                                             │
│          cb.recordSuccess()                                               │
│      }                                                                    │
│      return err                                                           │
│  }                                                                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Infrastructure

### Service Discovery

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       SERVICE DISCOVERY                                     │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  ┌────────────────────┐                                                    │
│  │  Service Registry  │                                                    │
│  │                   │                                                    │
│  │  Redis            │                                                    │
│  │                   │                                                    │
│  │  Key: service:user:1  │ ← Instance metadata                         │
│  │  Key: service:user:2  │ ← Instance metadata                         │
│  │  Key: service:order:1 │ ← Instance metadata                         │
│  │                   │                                                    │
│  └─────────┬──────────┘                                                    │
│            │                                                               │
│      ┌─────┴─────┬──────────────────┐                                    │
│      ▼           ▼                      ▼                                │
│  ┌────────┐  ┌────────┐          ┌────────┐                              │
│  │Register│  │Health  │          │Discover│                              │
│  │  on   │  │ Check │          │  Find  │                              │
│  │ Start │  │Heart- │          │Healthy │                              │
│  │       │  │ beat  │          │Instances│                              │
│  └────────┘  └────────┘          └────────┘                              │
│                                                                             │
│  Features:                                                                 │
│  • Automatic registration                                                 │
│  • Health checks with heartbeat                                          │
│  • DNS-based service discovery                                           │
│  • Load balancing                                                        │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Distributed Tracing

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       DISTRIBUTED TRACING                                   │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Trace: Request travels through multiple services                          │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │  Trace ID: abc-123                                                 │   │
│  │                                                                     │   │
│  │  ┌─────────┐    ┌─────────┐    ┌─────────┐    ┌─────────┐        │   │
│  │  │Gateway │───▶│  User   │───▶│ Order  │───▶│ Payment │        │   │
│  │  │ Span-1 │    │ Span-2  │    │ Span-3 │    │ Span-4  │        │   │
│  │  │        │    │         │    │        │    │         │        │   │
│  │  │ 10ms   │    │  25ms   │    │  15ms  │    │  30ms   │        │   │
│  │  └─────────┘    └─────────┘    └─────────┘    └─────────┘        │   │
│  │                                                                     │   │
│  │  Total: 80ms                                                       │   │
│  └─────────────────────────────────────────────────────────────────────┘   │
│                                                                             │
│  Implementation:                                                          │
│  • Trace context propagation                                             │
│  • Span creation at each service                                         │
│  • Automatic instrumentation                                            │
│  • Visualize in Jaeger/Grafana                                         │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

### Rate Limiting

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                       RATE LIMITING                                        │
├─────────────────────────────────────────────────────────────────────────────┤
│                                                                             │
│  Algorithm: Sliding Window (Redis Sorted Sets)                            │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐     │
│  │                                                             │     │
│  │  Key: rate_limit:api:/users                                │     │
│  │                                                             │     │
│  │  Sorted Set:                                               │     │
│  │  ┌─────────────────────────────────────────────────────┐     │     │
│  │  │ Score    │        Member (timestamp)            │     │     │
│  │  ├──────────┼───────────────────────────────────────┤     │     │
│  │  │ 1000.001 │  req_1001_1704067200001            │     │     │
│  │  │ 1000.002 │  req_1001_1704067200002            │     │     │
│  │  │ 1000.003 │  req_1001_1704067200003            │     │     │
│  │  │  ...     │  ...                                 │     │     │
│  │  │ 1060.000 │  req_1001_1704067260000            │     │     │
│  │  └──────────┴───────────────────────────────────────┘     │     │
│  │                                                             │     │
│  │  Window: 60 seconds                                       │     │
│  │  Max Requests: 100                                        │     │
│  │                                                             │     │
│  │  Operations:                                              │     │
│  │  1. ZREMRANGEBYSCORE - Remove old requests              │     │
│  │  2. ZCARD - Count requests in window                   │     │
│  │  3. ZADD - Add new request                             │     │
│  │  4. EXPIRE - Set key expiry                            │     │
│  │                                                             │     │
│  └─────────────────────────────────────────────────────────────┘     │
│                                                                             │
└─────────────────────────────────────────────────────────────────────────────┘
```

---

## Getting Started

### Quick Start

```bash
# Clone and start all services
cd ecommerce-microservices
docker-compose up -d

# Check status
docker-compose ps

# View logs
docker-compose logs -f
```

### Service URLs

| Service | URL |
|---------|-----|
| API Gateway | http://localhost:8080 |
| API Docs | http://localhost:8080/swagger |
| Kafka UI | http://localhost:8089 |
| Grafana | http://localhost:3000 (admin/admin123) |
| Prometheus | http://localhost:9090 |
| Jaeger | http://localhost:16686 |
| Redis Commander | http://localhost:8088 |
| Elasticsearch | http://localhost:9200 |

### API Examples

```bash
# Health Check
curl http://localhost:8080/health

# Register User
curl -X POST http://localhost:8080/api/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"test@example.com","password":"123456","name":"Test User"}'

# Login
curl -X POST http://localhost:8080/api/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"test@example.com","password":"123456"}'

# Get Products (public)
curl http://localhost:8080/api/products

# Create Order (protected)
curl -X POST http://localhost:8080/api/orders \
  -H "Authorization: Bearer <token>" \
  -H "Content-Type: application/json" \
  -d '{"items":[...],"shipping_address":"..."}'
```

---

## Technology Stack

| Category | Technology |
|----------|------------|
| **Languages** | Go, Node.js, Python |
| **API** | REST, gRPC, WebSocket |
| **Database** | PostgreSQL, Redis, Elasticsearch |
| **Message Queue** | Kafka, Redis Streams |
| **Monitoring** | Prometheus, Grafana, Jaeger |
| **Container** | Docker, Docker Compose |

---

## Interview Talking Points

### 1. Event-Driven Architecture
- Event sourcing for audit trail
- CQRS for read/write optimization
- Saga for distributed transactions

### 2. Resilience Patterns
- Circuit breaker for fault tolerance
- Rate limiting for protection
- Distributed locking for coordination

### 3. Scalability
- Kafka partitions for horizontal scaling
- Redis caching
- Service discovery

### 4. Reliability
- Outbox pattern for guaranteed delivery
- Idempotent operations
- Retry with exponential backoff

### 5. Observability
- Distributed tracing
- Metrics collection
- Log aggregation

---

## License

MIT License
