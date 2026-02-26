package config

import "os"

type Config struct {
	Port             string
	DBHost           string
	DBPort           string
	DBUser           string
	DBPassword       string
	DBName           string
	KafkaBrokers     string
	UserServiceURL   string
	ProductServiceURL string
}

func Load() *Config {
	return &Config{
		Port:             getEnv("PORT", "8083"),
		DBHost:           getEnv("DB_HOST", "localhost"),
		DBPort:           getEnv("DB_PORT", "5432"),
		DBUser:           getEnv("DB_USER", "ecommerce"),
		DBPassword:       getEnv("DB_PASSWORD", "ecommerce123"),
		DBName:           getEnv("DB_NAME", "ecommerce"),
		KafkaBrokers:     getEnv("KAFKA_BROKERS", "localhost:9092"),
		UserServiceURL:   getEnv("USER_SERVICE_URL", "http://localhost:8081"),
		ProductServiceURL: getEnv("PRODUCT_SERVICE_URL", "http://localhost:8082"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
