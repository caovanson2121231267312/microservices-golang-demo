package config

type Config struct {
	Port                    string
	JWTSecret               string
	UserServiceURL          string
	ProductServiceURL       string
	OrderServiceURL         string
	PaymentServiceURL       string
	NotificationServiceURL  string
	AnalyticsServiceURL     string
	WebsocketServiceURL     string
	RedisURL                string
}

func Load() *Config {
	return &Config{
		Port:                   getEnv("PORT", "8080"),
		JWTSecret:              getEnv("JWT_SECRET", "default-secret-key"),
		UserServiceURL:         getEnv("USER_SERVICE_URL", "http://localhost:8081"),
		ProductServiceURL:      getEnv("PRODUCT_SERVICE_URL", "http://localhost:8082"),
		OrderServiceURL:        getEnv("ORDER_SERVICE_URL", "http://localhost:8083"),
		PaymentServiceURL:       getEnv("PAYMENT_SERVICE_URL", "http://localhost:8084"),
		NotificationServiceURL:  getEnv("NOTIFICATION_SERVICE_URL", "http://localhost:8085"),
		AnalyticsServiceURL:     getEnv("ANALYTICS_SERVICE_URL", "http://localhost:8086"),
		WebsocketServiceURL:    getEnv("WEBSOCKET_SERVICE_URL", "http://localhost:8087"),
		RedisURL:               getEnv("REDIS_URL", "redis://localhost:6379"),
	}
}

func getEnv(key, defaultValue string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return defaultValue
}
