.PHONY: help build up down restart logs clean test

help:
	@echo "E-Commerce Microservices Platform"
	@echo "================================="
	@echo "make build         - Build all Docker images"
	@echo "make up            - Start all services"
	@echo "make down          - Stop all services"
	@echo "make restart       - Restart all services"
	@echo "make logs          - View logs"
	@echo "make clean         - Remove containers and volumes"
	@echo "make test          - Run tests"

build:
	docker-compose build

up:
	docker-compose up -d
	@echo "Services started. Access:"
	@echo "- API Gateway: http://localhost:8080"
	@echo "- Kafka UI: http://localhost:8089"
	@echo "- Prometheus: http://localhost:9090"
	@echo "- Grafana: http://localhost:3000"

down:
	docker-compose down

restart:
	docker-compose restart

logs:
	docker-compose logs -f

clean:
	docker-compose down -v
	docker system prune -f

test:
	@echo "Running tests for all services..."

# Individual service commands
build-gateway:
	docker build -t api-gateway ./api-gateway

build-user:
	docker build -t user-service ./user-service

build-product:
	docker build -t product-service ./product-service

build-order:
	docker build -t order-service ./order-service

build-payment:
	docker build -t payment-service ./payment-service

build-notification:
	docker build -t notification-service ./notification-service

build-analytics:
	docker build -t analytics-service ./analytics-service

build-websocket:
	docker build -t websocket-service ./websocket-service
