package config

import "os"

type Config struct {
	Port                 string
	DBHost               string
	DBPort               string
	DBUser               string
	DBPassword           string
	DBName               string
	KafkaBrokers         string
	SMTPHost            string
	SMTPPort            string
	SMTPUser            string
	SMTPPass            string
	WebsocketServiceURL string
}

func Load() *Config {
	return &Config{
		Port:                 getEnv("PORT", "8085"),
		DBHost:               getEnv("DB_HOST", "localhost"),
		DBPort:               getEnv("DB_PORT", "5432"),
		DBUser:               getEnv("DB_USER", "ecommerce"),
		DBPassword:           getEnv("DB_PASSWORD", "ecommerce123"),
		DBName:               getEnv("DB_NAME", "ecommerce"),
		KafkaBrokers:         getEnv("KAFKA_BROKERS", "localhost:9092"),
		SMTPHost:             getEnv("SMTP_HOST", "smtp.mailtrap.io"),
		SMTPPort:             getEnv("SMTP_PORT", "2525"),
		SMTPUser:             getEnv("SMTP_USER", ""),
		SMTPPass:             getEnv("SMTP_PASS", ""),
		WebsocketServiceURL:  getEnv("WEBSOCKET_SERVICE_URL", "http://localhost:8087"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
