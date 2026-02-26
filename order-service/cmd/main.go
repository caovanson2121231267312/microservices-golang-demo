package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ecommerce/order-service/internal/config"
	"github.com/ecommerce/order-service/internal/database"
	"github.com/ecommerce/order-service/internal/handler"
	"github.com/ecommerce/order-service/internal/kafka"
	"github.com/ecommerce/order-service/internal/repository"
	"github.com/ecommerce/order-service/internal/service"
)

func main() {
	cfg := config.Load()

	db, err := database.Connect(cfg)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	if err := database.Migrate(db); err != nil {
		log.Fatalf("Failed to run migrations: %v", err)
	}

	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Fatalf("Failed to create Kafka producer: %v", err)
	}
	defer producer.Close()

	orderRepo := repository.NewOrderRepository(db)
	orderItemRepo := repository.NewOrderItemRepository(db)

	orderService := service.NewOrderService(orderRepo, orderItemRepo, producer, cfg)
	h := handler.NewHandler(orderService)

	if err := h.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down order service...")
}
