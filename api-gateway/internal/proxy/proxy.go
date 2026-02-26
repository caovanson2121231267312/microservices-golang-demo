package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/ecommerce/api-gateway/internal/config"
	"github.com/sony/gobreaker"
)

// Proxy handles forwarding requests to backend services
type Proxy struct {
	cfg           *config.Config
	httpClient    *http.Client
	userService   *serviceClient
	productService *serviceClient
	orderService  *serviceClient
	paymentService *serviceClient
	notificationService *serviceClient
	analyticsService *serviceClient
	websocketService *serviceClient
}

type serviceClient struct {
	url    string
	client *http.Client
	cb     *gobreaker.CircuitBreaker
}

// NewProxy creates a new proxy with circuit breaker
func NewProxy(cfg *config.Config) *Proxy {
	settings := gobreaker.Settings{
		Name:        "service",
		MaxRequests: 3,
		Interval:    10 * time.Second,
		Timeout:     30 * time.Second,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			failureRatio := float64(counts.TotalFailures) / float64(counts.Requests)
			return counts.Requests >= 10 && failureRatio >= 0.5
		},
	}

	httpClient := &http.Client{
		Timeout: 30 * time.Second,
	}

	return &Proxy{
		cfg:           cfg,
		httpClient:    httpClient,
		userService:   newServiceClient(cfg.UserServiceURL, httpClient, settings),
		productService: newServiceClient(cfg.ProductServiceURL, httpClient, settings),
		orderService:  newServiceClient(cfg.OrderServiceURL, httpClient, settings),
		paymentService: newServiceClient(cfg.PaymentServiceURL, httpClient, settings),
		notificationService: newServiceClient(cfg.NotificationServiceURL, httpClient, settings),
		analyticsService: newServiceClient(cfg.AnalyticsServiceURL, httpClient, settings),
		websocketService: newServiceClient(cfg.WebsocketServiceURL, httpClient, settings),
	}
}

func newServiceClient(url string, httpClient *http.Client, settings gobreaker.Settings) serviceClient {
	return serviceClient{
		url:    url,
		client: httpClient,
		cb:     gobreaker.NewCircuitBreaker(settings),
	}
}

// Forward forwards a request to the specified service
func (p *Proxy) Forward(service, path string, method string, headers http.Header, body []byte) ([]byte, int, error) {
	var client *serviceClient

	switch service {
	case "user":
		client = &p.userService
	case "product":
		client = &p.productService
	case "order":
		client = &p.orderService
	case "payment":
		client = &p.paymentService
	case "notification":
		client = &p.notificationService
	case "analytics":
		client = &p.analyticsService
	case "websocket":
		client = &p.websocketService
	default:
		return nil, 0, fmt.Errorf("unknown service: %s", service)
	}

	url := fmt.Sprintf("%s%s", client.url, path)

	result, err := client.cb.Execute(func() (interface{}, error) {
		req, err := http.NewRequest(method, url, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}

		req.Header = headers.Clone()
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()

		respBody, err := io.ReadAll(resp.Body)
		if err != nil {
			return nil, err
		}

		return respBody, nil
	})

	if err != nil {
		log.Printf("Circuit breaker error for service %s: %v", service, err)
		return nil, http.StatusServiceUnavailable, fmt.Errorf("service unavailable: %s", service)
	}

	respBytes := result.([]byte)
	return respBytes, http.StatusOK, nil
}

// ForwardToUser forwards request to user service
func (p *Proxy) ForwardToUser(path string, method string, headers http.Header, body []byte) ([]byte, int, error) {
	return p.Forward("user", path, method, headers, body)
}

// ForwardToProduct forwards request to product service
func (p *Proxy) ForwardToProduct(path string, method string, headers http.Header, body []byte) ([]byte, int, error) {
	return p.Forward("product", path, method, headers, body)
}

// ForwardToOrder forwards request to order service
func (p *Proxy) ForwardToOrder(path string, method string, headers http.Header, body []byte) ([]byte, int, error) {
	return p.Forward("order", path, method, headers, body)
}

// ForwardToPayment forwards request to payment service
func (p *Proxy) ForwardToPayment(path string, method string, headers http.Header, body []byte) ([]byte, int, error) {
	return p.Forward("payment", path, method, headers, body)
}

// ForwardToNotification forwards request to notification service
func (p *Proxy) ForwardToNotification(path string, method string, headers http.Header, body []byte) ([]byte, int, error) {
	return p.Forward("notification", path, method, headers, body)
}

// ForwardToAnalytics forwards request to analytics service
func (p *Proxy) ForwardToAnalytics(path string, method string, headers http.Header, body []byte) ([]byte, int, error) {
	return p.Forward("analytics", path, method, headers, body)
}

// ParseJSON parses JSON response
func ParseJSON(data []byte, v interface{}) error {
	return json.Unmarshal(data, v)
}

// ReadBody reads request body
func ReadBody(c interface{ GetBody() (io.ReadCloser, error) }) ([]byte, error) {
	body, err := c.GetBody()
	if err != nil {
		return nil, err
	}
	defer body.Close()
	return io.ReadAll(body)
}
