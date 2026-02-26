package main

import (
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/ecommerce/product-service/internal/config"
	"github.com/ecommerce/product-service/internal/database"
	"github.com/ecommerce/product-service/internal/handler"
	"github.com/ecommerce/product-service/internal/kafka"
	"github.com/ecommerce/product-service/internal/repository"
	"github.com/ecommerce/product-service/internal/service"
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

	productRepo := repository.NewProductRepository(db)
	categoryRepo := repository.NewCategoryRepository(db)

	productService := service.NewProductService(productRepo, categoryRepo, producer)
	h := handler.NewHandler(productService)

	if err := h.Start(); err != nil {
		log.Fatalf("Failed to start server: %v", err)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down product service...")
}
