package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ecommerce/notification-service/internal/config"
	"github.com/ecommerce/notification-service/internal/database"
	"github.com/ecommerce/notification-service/internal/handler"
	"github.com/ecommerce/notification-service/internal/kafka"
	"github.com/ecommerce/notification-service/internal/repository"
	"github.com/ecommerce/notification-service/internal/service"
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

	// Initialize Kafka consumer
	consumer, err := kafka.NewConsumer(cfg.KafkaBrokers)
	if err != nil {
		log.Fatalf("Failed to create Kafka consumer: %v", err)
	}
	defer consumer.Close()

	notificationRepo := repository.NewNotificationRepository(db)
	notificationService := service.NewNotificationService(notificationRepo, consumer, cfg)
	h := handler.NewHandler(notificationService)

	// Start Kafka consumer in background
	go notificationService.StartConsuming()

	if err := h.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down notification service...")
}
