# E-Commerce Microservices Platform

A comprehensive microservices architecture demo project for interview purposes, showcasing enterprise-level distributed system design with Go, Python, NodeJS, Kafka, PostgreSQL, and more.

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                           API Gateway (Go :8080)                      │
│                   JWT Auth | Rate Limit | Circuit Breaker            │
└─────────────────────────────────────────────────────────────────────┘
         │           │           │           │           │
         ▼           ▼           ▼           ▼           ▼
   ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐ ┌─────────┐
   │  User   │ │ Product │ │  Order  │ │ Payment │ │Notifica-│
   │ Service │ │ Service │ │ Service │ │ Service │ │  tion   │
   │  (Go)   │ │  (Go)   │ │  (Go)   │ │(NodeJS) │ │  (Go)   │
   │  :8081  │ │  :8082  │ │  :8083  │ │  :8084  │ │  :8085  │
   └────┬────┘ └────┬────┘ └────┬────┘ └────┬────┘ └────┬────┘
        │           │           │           │           │
        └───────────┴───────────┴─────┬─────┴───────────┘
                                      │
                    ┌─────────────────┴─────────────────┐
                    │         Kafka Message Broker       │
                    │      (Topics: orders, payments,   │
                    │       users, products, etc.)      │
                    └─────────────────┬─────────────────┘
                                      │
        ┌─────────────────────────────┼─────────────────────────────┐
        │                             │                             │
        ▼                             ▼                             ▼
┌───────────────┐           ┌───────────────┐           ┌───────────────┐
│   Analytics   │           │   WebSocket   │           │    Database   │
│   Service     │           │   Service     │           │   (PostgreSQL)│
│   (Python)   │           │   (NodeJS)    │           │     :5432     │
│     :8086     │           │     :8087     │           └───────────────┘
└───────────────┘           └───────────────┘
```

## Technology Stack

| Service | Technology | Port | Description |
|---------|------------|------|-------------|
| API Gateway | Go + Gin | 8080 | Main entry, routing, auth |
| User Service | Go + Gin | 8081 | User management, auth |
| Product Service | Go + Gin | 8082 | Product catalog |
| Order Service | Go + Gin | 8083 | Order processing |
| Payment Service | NodeJS + Express | 8084 | Payment processing |
| Notification Service | Go + Gin | 8085 | Email, SMS, Push |
| Analytics Service | Python + Flask | 8086 | Business intelligence |
| WebSocket Service | NodeJS + WS | 8087 | Real-time updates |
| Kafka | Confluent | 9092 | Message broker |
| PostgreSQL | PostgreSQL 15 | 5432 | Primary database |
| Redis | Redis 7 | 6379 | Cache & Session |
| Prometheus | Prometheus | 9090 | Metrics |
| Grafana | Grafana | 3000 | Monitoring |

## Features

### API Gateway
- JWT Authentication & Authorization
- Request routing to microservices
- Rate limiting
- Circuit breaker pattern
- Request/Response logging
- CORS support

### User Service (Go)
- User registration & login
- JWT token management (access + refresh tokens)
- Profile management
- Address book (multiple addresses)
- User roles (Admin, Customer, Merchant)
- Login history tracking
- Password reset flow
- Kafka events for user lifecycle

### Product Service (Go)
- Product CRUD operations
- Category management
- Search & filtering (price range, category)
- Inventory management
- Product variants (size, color)
- Kafka events for product updates

### Order Service (Go)
- Order creation & processing
- Order state machine (Pending → Paid → Shipped → Delivered)
- Order history
- Order cancellation
- Order tracking with status history
- Inventory reservation via Kafka
- Saga pattern for distributed transactions

### Payment Service (NodeJS)
- Payment processing (mock Stripe)
- Multiple payment methods
- Refund processing
- Transaction history
- Webhook handling
- Kafka events for payment status

### Notification Service (Go)
- Email notifications (SMTP mock)
- SMS notifications (mock)
- Push notifications (FCM mock)
- In-app notifications
- Real-time delivery via WebSocket
- Kafka consumer for events

### Analytics Service (Python)
- Sales analytics dashboard
- User behavior tracking
- Revenue reports
- Product performance
- Order analytics
- Daily/Monthly summaries

### WebSocket Service (NodeJS)
- Real-time order status updates
- Live notification delivery
- User presence tracking
- Connection management
- Channel subscriptions

## Getting Started

### Prerequisites
- Docker & Docker Compose
- Make (optional)

### Quick Start

```bash
# Clone the project
cd ecommerce-microservices

# Start all services
docker-compose up -d

# Or use Make
make up
```

### Access Points
- **API Gateway**: http://localhost:8080
- **Kafka UI**: http://localhost:8089
- **Prometheus**: http://localhost:9090
- **Grafana**: http://localhost:3000 (admin/admin123)

## API Endpoints

### Authentication
```
POST /api/auth/register     - Register new user
POST /api/auth/login        - Login
POST /api/auth/refresh      - Refresh token
```

### Products (Public)
```
GET /api/products           - List products
GET /api/products/:id       - Get product
GET /api/products/search    - Search products
GET /api/categories        - List categories
```

### Orders (Protected)
```
POST /api/orders            - Create order
GET /api/orders            - List orders
GET /api/orders/:id        - Get order
PUT /api/orders/:id/cancel - Cancel order
GET /api/orders/:id/track  - Track order
```

### Payments
```
POST /api/payments/create   - Create payment
GET /api/payments/:id      - Get payment
POST /api/payments/:id/refund - Refund
```

### Notifications
```
GET /api/notifications      - Get notifications
PUT /api/notifications/:id/read - Mark read
PUT /api/notifications/read-all - Mark all read
```

### Analytics (Admin)
```
GET /api/admin/analytics/sales     - Sales data
GET /api/admin/analytics/users     - User analytics
GET /api/admin/analytics/products - Product analytics
```

## Kafka Topics

```
user.events        - User created/updated events
order.events       - Order lifecycle events
payment.events     - Payment status events
product.events     - Product updates
notification.events - Notification triggers
analytics.events   - Analytics data
```

## Database Schema

### Users
- id, email, password_hash, name, phone, role, created_at

### Products
- id, name, description, price, category_id, inventory, sku, images

### Orders
- id, user_id, status, total_amount, shipping_address, tracking_number

### Payments
- id, order_id, amount, method, status, transaction_id

### Notifications
- id, user_id, type, title, body, read, created_at

## Interview Talking Points

1. **Microservices Architecture**: Service decomposition, independent deployment
2. **Event-Driven Architecture**: Kafka for async communication, eventual consistency
3. **API Gateway Pattern**: Single entry point, authentication, rate limiting
4. **Database per Service**: Data isolation, polyglot persistence
5. **Circuit Breaker**: Fault tolerance, resilience
6. **Saga Pattern**: Distributed transactions across services
7. **Authentication**: JWT tokens, refresh tokens, role-based access
8. **Real-time**: WebSocket for live updates
9. **Observability**: Logging, monitoring (Prometheus/Grafana)

## Project Structure

```
ecommerce-microservices/
├── api-gateway/          # Go API Gateway
├── user-service/         # Go User Service
├── product-service/       # Go Product Service
├── order-service/         # Go Order Service
├── payment-service/       # NodeJS Payment Service
├── notification-service/  # Go Notification Service
├── analytics-service/     # Python Analytics Service
├── websocket-service/     # NodeJS WebSocket Service
├── docker-compose.yml    # Infrastructure setup
├── Makefile             # Build commands
└── README.md           # This file
```

## Building & Running

```bash
# Build all services
make build

# Start services
make up

# View logs
make logs

# Stop services
make down

# Clean up
make clean

# Build individual service
make build-gateway
make build-user
# ... etc
```

## Environment Variables

See `docker-compose.yml` for default values. Key variables:

- `JWT_SECRET`: Secret for JWT signing
- `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`: PostgreSQL config
- `KAFKA_BROKERS`: Kafka broker addresses
- `REDIS_URL`: Redis connection URL

## License

MIT License
#   m i c r o s e r v i c e s - g o l a n g - d e m o  
 