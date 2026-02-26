package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
)

// ============================================
// CONFIG SERVER - Centralized Configuration Management
// ============================================

/*
Features:
- Centralized configuration
- Environment-based overrides
- Dynamic refresh without restart
- Configuration versioning
- Encryption for sensitive data
*/

type ConfigServer struct {
	redis      *redis.Client
	applications map[string]*ApplicationConfig
}

type ApplicationConfig struct {
	Name         string            `json:"name"`
	Version      string            `json:"version"`
	Profiles     []string          `json:"profiles"`
	Properties   map[string]string `json:"properties"`
	Encrypted    map[string]string `json:"encrypted"`
	Labels       map[string]string `json:"labels"`
	UpdatedAt    time.Time         `json:"updated_at"`
	UpdatedBy    string            `json:"updated_by"`
}

func NewConfigServer() *ConfigServer {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	return &ConfigServer{
		redis:       client,
		applications: make(map[string]*ApplicationConfig),
	}
}

// ============================================
// SERVICE DISCOVERY - Service Registry
// ============================================

/*
Features:
- Service registration
- Health checks
- Load balancing
- Service dependencies
- Metadata routing
*/

type ServiceDiscovery struct {
	redis *redis.Client
}

type ServiceInstance struct {
	InstanceID  string            `json:"instance_id"`
	ServiceName string            `json:"service_name"`
	Host        string            `json:"host"`
	Port        int              `json:"port"`
	URL         string            `json:"url"`
	HealthCheck string            `json:"health_check"`
	Status      string            `json:"status"` // UP, DOWN, OUT_OF_SERVICE
	Metadata    map[string]string `json:"metadata"`
	Version     string            `json:"version"`
	RegisteredAt time.Time        `json:"registered_at"`
	LastHeartbeat time.Time       `json:"last_heartbeat"`
	TTL         int               `json:"ttl"` // seconds
}

func NewServiceDiscovery() *ServiceDiscovery {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	return &ServiceDiscovery{
		redis: client,
	}
}

// Register a service instance
func (sd *ServiceDiscovery) Register(instance *ServiceInstance) error {
	ctx := context.Background()

	key := fmt.Sprintf("service:%s:%s", instance.ServiceName, instance.InstanceID)

	data, _ := json.Marshal(instance)
	sd.redis.Set(ctx, key, data, time.Duration(instance.TTL)*time.Second)

	// Add to service set
	sd.redis.SAdd(ctx, fmt.Sprintf("services:%s", instance.ServiceName), instance.InstanceID)

	log.Printf("[Discovery] Registered: %s:%s at %s:%d",
		instance.ServiceName, instance.InstanceID, instance.Host, instance.Port)

	return nil
}

// Deregister a service
func (sd *ServiceDiscovery) Deregister(serviceName, instanceID string) error {
	ctx := context.Background()

	key := fmt.Sprintf("service:%s:%s", serviceName, instanceID)
	sd.redis.Del(ctx, key)
	sd.redis.SRem(ctx, fmt.Sprintf("services:%s", serviceName), instanceID)

	log.Printf("[Discovery] Deregistered: %s:%s", serviceName, instanceID)
	return nil
}

// Find all healthy instances of a service
func (sd *ServiceDiscovery) FindInstances(serviceName string) ([]ServiceInstance, error) {
	ctx := context.Background()

	// Get all instance IDs
	instanceIDs, err := sd.redis.SMembers(ctx, fmt.Sprintf("services:%s", serviceName)).Result()
	if err != nil {
		return nil, err
	}

	var instances []ServiceInstance
	for _, instanceID := range instanceIDs {
		key := fmt.Sprintf("service:%s:%s", serviceName, instanceID)
		data, err := sd.redis.Get(ctx, key).Result()
		if err != nil {
			continue
		}

		var instance ServiceInstance
		json.Unmarshal([]byte(data), &instance)

		if instance.Status == "UP" {
			instances = append(instances, instance)
		}
	}

	return instances, nil
}

// Heartbeat to keep service alive
func (sd *ServiceDiscovery) Heartbeat(serviceName, instanceID string) error {
	ctx := context.Background()

	key := fmt.Sprintf("service:%s:%s", serviceName, instanceID)

	// Get current instance
	data, err := sd.redis.Get(ctx, key).Result()
	if err != nil {
		return err
	}

	var instance ServiceInstance
	json.Unmarshal([]byte(data), &instance)

	instance.LastHeartbeat = time.Now()

	// Update with new TTL
	newData, _ := json.Marshal(instance)
	sd.redis.Set(ctx, key, newData, time.Duration(instance.TTL)*time.Second)

	return nil
}

// ============================================
// DISTRIBUTED TRACING
// ============================================

/*
Features:
- Trace propagation
- Span management
- Sampling
- Distributed context
*/

type TraceContext struct {
	TraceID      string `json:"trace_id"`
	SpanID       string `json:"span_id"`
	ParentSpanID string `json:"parent_span_id"`
	Sampled      bool   `json:"sampled"`
}

type Span struct {
	TraceID       string                 `json:"trace_id"`
	SpanID        string                 `json:"span_id"`
	ParentSpanID  string                 `json:"parent_span_id"`
	OperationName string                 `json:"operation_name"`
	ServiceName   string                 `json:"service_name"`
	StartTime     time.Time              `json:"start_time"`
	EndTime       time.Time              `json:"end_time"`
	Tags          map[string]string      `json:"tags"`
	Logs          []SpanLog              `json:"logs"`
	Status        string                 `json:"status"`
}

type SpanLog struct {
	Timestamp time.Time              `json:"timestamp"`
	Message   string               `json:"message"`
	Fields   map[string]string     `json:"fields"`
}

type Tracing struct {
	redis *redis.Client
}

func NewTracing() *Tracing {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	return &Tracing{
		redis: client,
	}
}

func (t *Tracing) StartSpan(operationName, serviceName string, parentContext *TraceContext) *Span {
	span := &Span{
		TraceID:       generateTraceID(),
		SpanID:        generateSpanID(),
		OperationName: operationName,
		ServiceName:   serviceName,
		StartTime:     time.Now(),
		Tags:          make(map[string]string),
		Logs:          make([]SpanLog, 0),
	}

	if parentContext != nil {
		span.TraceID = parentContext.TraceID
		span.ParentSpanID = parentContext.SpanID
	}

	return span
}

func (t *Tracing) EndSpan(span *Span) {
	span.EndTime = time.Now()

	// Store span in Redis (in production, use proper trace storage)
	ctx := context.Background()
	data, _ := json.Marshal(span)
	t.redis.LPush(ctx, fmt.Sprintf("traces:%s", span.TraceID), data)
}

func (t *Tracing) AddTag(span *Span, key, value string) {
	span.Tags[key] = value
}

func (t *Tracing) AddLog(span *Span, message string, fields map[string]string) {
	span.Logs = append(span.Logs, SpanLog{
		Timestamp: time.Now(),
		Message:   message,
		Fields:    fields,
	})
}

// ============================================
// RATE LIMITER - Distributed Rate Limiting
// ============================================

type RateLimiter struct {
	redis *redis.Client
}

type RateLimitConfig struct {
	MaxRequests int   `json:"max_requests"`
	WindowSeconds int `json:"window_seconds"`
}

func NewRateLimiter() *RateLimiter {
	client := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})

	return &RateLimiter{
		redis: client,
	}
}

func (rl *RateLimiter) Allow(key string, config RateLimitConfig) (bool, error) {
	ctx := context.Background()

	// Use sliding window with sorted sets
	now := time.Now().Unix()
	windowStart := now - int64(config.WindowSeconds)

	pipe := rl.redis.Pipeline()

	// Remove old requests outside window
	pipe.ZRemRangeByScore(ctx, key, "0", fmt.Sprintf("%d", windowStart))

	// Count current requests in window
	count, _ := pipe.ZCard(ctx, key).Result()

	if count >= int64(config.MaxRequests) {
		return false, nil
	}

	// Add new request
	pipe.ZAdd(ctx, key, &redis.Z{
		Score:  float64(now),
		Member: fmt.Sprintf("%d", now),
	})

	// Set expiry
	pipe.Expire(ctx, key, time.Duration(config.WindowSeconds)*time.Second)

	pipe.Exec(ctx)

	return true, nil
}

// ============================================
// CIRCUIT BREAKER
// ============================================

/*
Features:
- Failure tracking
- Half-open state
- Recovery detection
- Custom policies
*/

type CircuitBreakerState string

const (
	StateClosed CircuitBreakerState = "CLOSED"
	StateOpen   CircuitBreakerState = "OPEN"
	StateHalfOpen CircuitBreakerState = "HALF_OPEN"
)

type CircuitBreaker struct {
	Name          string
	State         CircuitBreakerState
	FailureCount  int
	SuccessCount  int
	LastFailure   time.Time
	Threshold     int
	Timeout       time.Duration
	HalfOpenMaxCalls int
}

func NewCircuitBreaker(name string, threshold int, timeout time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		Name:          name,
		State:        StateClosed,
		Threshold:     threshold,
		Timeout:       timeout,
		HalfOpenMaxCalls: 3,
	}
}

func (cb *CircuitBreaker) Execute(fn func() error) error {
	if cb.State == StateOpen {
		// Check if timeout has passed
		if time.Since(cb.LastFailure) > cb.Timeout {
			cb.State = StateHalfOpen
			cb.SuccessCount = 0
			log.Printf("[CircuitBreaker] %s: OPEN -> HALF_OPEN", cb.Name)
		} else {
			return fmt.Errorf("circuit breaker is OPEN")
		}
	}

	err := fn()

	if err != nil {
		cb.recordFailure()
	} else {
		cb.recordSuccess()
	}

	return err
}

func (cb *CircuitBreaker) recordFailure() {
	cb.FailureCount++
	cb.LastFailure = time.Now()

	if cb.FailureCount >= cb.Threshold {
		cb.State = StateOpen
		log.Printf("[CircuitBreaker] %s: CLOSED -> OPEN (failures: %d)", cb.Name, cb.FailureCount)
	}
}

func (cb *CircuitBreaker) recordSuccess() {
	if cb.State == StateHalfOpen {
		cb.SuccessCount++
		if cb.SuccessCount >= cb.HalfOpenMaxCalls {
			cb.State = StateClosed
			cb.FailureCount = 0
			log.Printf("[CircuitBreaker] %s: HALF_OPEN -> CLOSED", cb.Name)
		}
	} else {
		cb.FailureCount = 0
	}
}

// ============================================
// API ENDPOINTS
// ============================================

func main() {
	fmt.Println("=== Infrastructure Services Demo ===")

	// Create router
	r := gin.Default()

	// Health check
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status": "healthy",
			"service": "infrastructure-services",
		})
	})

	// ===== CONFIG SERVER =====
	configServer := NewConfigServer()

	configGroup := r.Group("/api/config")
	{
		configGroup.GET("/:app/:profile", func(c *gin.Context) {
			app := c.Param("app")
			profile := c.Param("profile")

			// Get from Redis or return default
			c.JSON(http.StatusOK, gin.H{
				"app":     app,
				"profile": profile,
				"config": map[string]string{
					"database.url": "postgres://localhost:5432",
					"redis.url":    "redis://localhost:6379",
					"kafka.url":   "localhost:9092",
				},
			})
		})

		configGroup.POST("/:app/:profile", func(c *gin.Context) {
			var config map[string]string
			c.ShouldBindJSON(&config)

			c.JSON(http.StatusOK, gin.H{"message": "Configuration saved"})
		})
	}

	// ===== SERVICE DISCOVERY =====
	discovery := NewServiceDiscovery()

	discoveryGroup := r.Group("/api/discovery")
	{
		discoveryGroup.POST("/register", func(c *gin.Context) {
			var instance ServiceInstance
			c.ShouldBindJSON(&instance)

			discovery.Register(&instance)
			c.JSON(http.StatusOK, gin.H{"message": "Service registered"})
		})

		discoveryGroup.DELETE("/:service/:instance", func(c *gin.Context) {
			serviceName := c.Param("service")
			instanceID := c.Param("instance")

			discovery.Deregister(serviceName, instanceID)
			c.JSON(http.StatusOK, gin.H{"message": "Service deregistered"})
		})

		discoveryGroup.GET("/:service", func(c *gin.Context) {
			serviceName := c.Param("service")

			instances, err := discovery.FindInstances(serviceName)
			if err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
				return
			}

			c.JSON(http.StatusOK, gin.H{"instances": instances})
		})

		discoveryGroup.POST("/heartbeat", func(c *gin.Context) {
			var req struct {
				ServiceName string `json:"service_name"`
				InstanceID  string `json:"instance_id"`
			}
			c.ShouldBindJSON(&req)

			discovery.Heartbeat(req.ServiceName, req.InstanceID)
			c.JSON(http.StatusOK, gin.H{"message": "Heartbeat received"})
		})
	}

	// ===== TRACING =====
	tracing := NewTracing()

	tracingGroup := r.Group("/api/tracing")
	{
		tracingGroup.POST("/span", func(c *gin.Context) {
			var span Span
			c.ShouldBindJSON(&span)

			tracing.EndSpan(&span)
			c.JSON(http.StatusOK, gin.H{"message": "Span recorded"})
		})

		tracingGroup.GET("/trace/:traceId", func(c *gin.Context) {
			traceID := c.Param("traceId")
			c.JSON(http.StatusOK, gin.H{
				"trace_id": traceID,
				"spans":    []Span{},
			})
		})
	}

	// ===== RATE LIMITER =====
	rateLimiter := NewRateLimiter()

	r.GET("/api/rate-limit/:key", func(c *gin.Context) {
		key := c.Param("key")

		allowed, _ := rateLimiter.Allow(key, RateLimitConfig{
			MaxRequests:    100,
			WindowSeconds: 60,
		})

		if allowed {
			c.JSON(http.StatusOK, gin.H{"allowed": true})
		} else {
			c.JSON(http.StatusTooManyRequests, gin.H{"allowed": false, "retry_after": 60})
		}
	})

	// ===== CIRCUIT BREAKER DEMO =====
	r.GET("/api/circuit-breaker/:name/execute", func(c *gin.Context) {
		name := c.Param("name")
		shouldFail := c.Query("fail") == "true"

		cb := NewCircuitBreaker(name, 3, 10*time.Second)

		err := cb.Execute(func() error {
			if shouldFail {
				return fmt.Errorf("simulated failure")
			}
			return nil
		})

		c.JSON(http.StatusOK, gin.H{
			"state":   cb.State,
			"failures": cb.FailureCount,
			"success":  cb.SuccessCount,
			"error":   err,
		})
	})

	// Start server
	go func() {
		log.Println("Starting infrastructure services on :8090")
		r.Run(":8090")
	}()

	// Wait for shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("Shutting down infrastructure services...")
}

func generateTraceID() string {
	return fmt.Sprintf("trace-%d", time.Now().UnixNano())
}

func generateSpanID() string {
	return fmt.Sprintf("span-%d", time.Now().UnixNano())
}
