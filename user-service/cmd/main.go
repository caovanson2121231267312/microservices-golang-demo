package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ecommerce/user-service/internal/config"
	"github.com/ecommerce/user-service/internal/database"
	"github.com/ecommerce/user-service/internal/handler"
	"github.com/ecommerce/user-service/internal/kafka"
	"github.com/ecommerce/user-service/internal/repository"
	"github.com/ecommerce/user-service/internal/service"
)

func main() {
	// Load configuration
	cfg := config.Load()

	// Initialize database
	db, err := database.Connect(cfg)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	// Run migrations
	if err := database.Migrate(db); err != nil {
		log.Fatalf("Failed to run migrations: %v", err)
	}

	// Initialize Kafka producer
	producer, err := kafka.NewProducer(cfg.KafkaBrokers)
	if err != nil {
		log.Fatalf("Failed to create Kafka producer: %v", err)
	}
	defer producer.Close()

	// Initialize repository
	userRepo := repository.NewUserRepository(db)
	addressRepo := repository.NewAddressRepository(db)

	// Initialize service
	userService := service.NewUserService(userRepo, addressRepo, producer, cfg.JWTSecret)

	// Initialize handler
	h := handler.NewHandler(userService, cfg)

	// Start HTTP server
	if err := h.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}

	// Wait for interrupt signal for graceful shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down user service...")
}
