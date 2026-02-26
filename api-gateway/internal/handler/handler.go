package handler

import (
	"io"
	"log"
	"net/http"

	"github.com/ecommerce/api-gateway/internal/config"
	"github.com/ecommerce/api-gateway/internal/middleware"
	"github.com/ecommerce/api-gateway/internal/proxy"
	"github.com/gin-gonic/gin"
)

// Handler handles HTTP requests
type Handler struct {
	proxy *proxy.Proxy
	cfg   *config.Config
}

// NewHandler creates a new handler
func NewHandler(p *proxy.Proxy, cfg *config.Config) *Handler {
	return &Handler{
		proxy: p,
		cfg:   cfg,
	}
}

// SetupRouter sets up the router
func (h *Handler) SetupRouter() *gin.Engine {
	r := gin.Default()

	// Apply global middleware
	r.Use(middleware.CORSMiddleware())
	r.Use(middleware.RateLimiter())

	// Health check
	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{
			"status":  "healthy",
			"service": "api-gateway",
		})
	})

	// Public routes
	api := r.Group("/api")
	{
		// Auth routes (no auth required)
		auth := api.Group("/auth")
		{
			auth.POST("/register", h.handleRegister)
			auth.POST("/login", h.handleLogin)
			auth.POST("/refresh", h.handleRefreshToken)
		}

		// Product routes (public)
		products := api.Group("/products")
		{
			products.GET("", h.handleGetProducts)
			products.GET("/:id", h.handleGetProduct)
			products.GET("/search", h.handleSearchProducts)
		}

		// Categories (public)
		api.GET("/categories", h.handleGetCategories)
	}

	// Protected routes
	protected := api.Group("")
	protected.Use(middleware.AuthMiddleware(h.cfg.JWTSecret))
	{
		// User routes
		users := protected.Group("/users")
		{
			users.GET("/profile", h.handleGetProfile)
			users.PUT("/profile", h.handleUpdateProfile)
			users.POST("/addresses", h.handleAddAddress)
			users.GET("/addresses", h.handleGetAddresses)
			users.PUT("/addresses/:id", h.handleUpdateAddress)
			users.DELETE("/addresses/:id", h.handleDeleteAddress)
		}

		// Order routes
		orders := protected.Group("/orders")
		{
			orders.POST("", h.handleCreateOrder)
			orders.GET("", h.handleGetOrders)
			orders.GET("/:id", h.handleGetOrder)
			orders.PUT("/:id/cancel", h.handleCancelOrder)
			orders.GET("/:id/track", h.handleTrackOrder)
		}

		// Payment routes
		payments := protected.Group("/payments")
		{
			payments.POST("/create", h.handleCreatePayment)
			payments.GET("/:id", h.handleGetPayment)
			payments.POST("/:id/refund", h.handleRefundPayment)
		}

		// Notification routes
		notifications := protected.Group("/notifications")
		{
			notifications.GET("", h.handleGetNotifications)
			notifications.PUT("/:id/read", h.handleMarkNotificationRead)
			notifications.PUT("/read-all", h.handleMarkAllNotificationsRead)
		}

		// Analytics routes (admin)
		admin := protected.Group("/admin")
		admin.Use(func(c *gin.Context) {
			role, _ := c.Get("role")
			if role != "admin" {
				c.JSON(http.StatusForbidden, gin.H{"error": "Admin access required"})
				c.Abort()
				return
			}
			c.Next()
		})
		{
			admin.GET("/analytics/sales", h.handleGetSalesAnalytics)
			admin.GET("/analytics/users", h.handleGetUserAnalytics)
			admin.GET("/analytics/products", h.handleGetProductAnalytics)
		}
	}

	// WebSocket upgrade
	r.GET("/ws", h.handleWebSocket)

	return r
}

// Helper function to forward request to backend service
func (h *Handler) forward(service string, path string, method string, c *gin.Context) {
	body, _ := io.ReadAll(c.Request.Body)
	defer c.Request.Body.Close()

	headers := c.Request.Header

	resp, status, err := h.proxy.Forward(service, path, method, headers, body)
	if err != nil {
		log.Printf("Error forwarding to %s: %v", service, err)
		c.JSON(http.StatusBadGateway, gin.H{"error": err.Error()})
		return
	}

	c.Data(status, "application/json", resp)
}

func (h *Handler) handleRegister(c *gin.Context) {
	h.forward("user", "/api/users/register", "POST", c)
}

func (h *Handler) handleLogin(c *gin.Context) {
	h.forward("user", "/api/users/login", "POST", c)
}

func (h *Handler) handleRefreshToken(c *gin.Context) {
	h.forward("user", "/api/users/refresh", "POST", c)
}

func (h *Handler) handleGetProducts(c *gin.Context) {
	h.forward("product", "/api/products?"+c.Request.URL.RawQuery, "GET", c)
}

func (h *Handler) handleGetProduct(c *gin.Context) {
	id := c.Param("id")
	h.forward("product", "/api/products/"+id, "GET", c)
}

func (h *Handler) handleSearchProducts(c *gin.Context) {
	h.forward("product", "/api/products/search?"+c.Request.URL.RawQuery, "GET", c)
}

func (h *Handler) handleGetCategories(c *gin.Context) {
	h.forward("product", "/api/categories", "GET", c)
}

func (h *Handler) handleGetProfile(c *gin.Context) {
	h.forward("user", "/api/users/profile", "GET", c)
}

func (h *Handler) handleUpdateProfile(c *gin.Context) {
	h.forward("user", "/api/users/profile", "PUT", c)
}

func (h *Handler) handleAddAddress(c *gin.Context) {
	h.forward("user", "/api/users/addresses", "POST", c)
}

func (h *Handler) handleGetAddresses(c *gin.Context) {
	h.forward("user", "/api/users/addresses", "GET", c)
}

func (h *Handler) handleUpdateAddress(c *gin.Context) {
	id := c.Param("id")
	h.forward("user", "/api/users/addresses/"+id, "PUT", c)
}

func (h *Handler) handleDeleteAddress(c *gin.Context) {
	id := c.Param("id")
	h.forward("user", "/api/users/addresses/"+id, "DELETE", c)
}

func (h *Handler) handleCreateOrder(c *gin.Context) {
	h.forward("order", "/api/orders", "POST", c)
}

func (h *Handler) handleGetOrders(c *gin.Context) {
	h.forward("order", "/api/orders?"+c.Request.URL.RawQuery, "GET", c)
}

func (h *Handler) handleGetOrder(c *gin.Context) {
	id := c.Param("id")
	h.forward("order", "/api/orders/"+id, "GET", c)
}

func (h *Handler) handleCancelOrder(c *gin.Context) {
	id := c.Param("id")
	h.forward("order", "/api/orders/"+id+"/cancel", "PUT", c)
}

func (h *Handler) handleTrackOrder(c *gin.Context) {
	id := c.Param("id")
	h.forward("order", "/api/orders/"+id+"/track", "GET", c)
}

func (h *Handler) handleCreatePayment(c *gin.Context) {
	h.forward("payment", "/api/payments/create", "POST", c)
}

func (h *Handler) handleGetPayment(c *gin.Context) {
	id := c.Param("id")
	h.forward("payment", "/api/payments/"+id, "GET", c)
}

func (h *Handler) handleRefundPayment(c *gin.Context) {
	id := c.Param("id")
	h.forward("payment", "/api/payments/"+id+"/refund", "POST", c)
}

func (h *Handler) handleGetNotifications(c *gin.Context) {
	h.forward("notification", "/api/notifications?"+c.Request.URL.RawQuery, "GET", c)
}

func (h *Handler) handleMarkNotificationRead(c *gin.Context) {
	id := c.Param("id")
	h.forward("notification", "/api/notifications/"+id+"/read", "PUT", c)
}

func (h *Handler) handleMarkAllNotificationsRead(c *gin.Context) {
	h.forward("notification", "/api/notifications/read-all", "PUT", c)
}

func (h *Handler) handleGetSalesAnalytics(c *gin.Context) {
	h.forward("analytics", "/api/analytics/sales?"+c.Request.URL.RawQuery, "GET", c)
}

func (h *Handler) handleGetUserAnalytics(c *gin.Context) {
	h.forward("analytics", "/api/analytics/users?"+c.Request.URL.RawQuery, "GET", c)
}

func (h *Handler) handleGetProductAnalytics(c *gin.Context) {
	h.forward("analytics", "/api/analytics/products?"+c.Request.URL.RawQuery, "GET", c)
}

func (h *Handler) handleWebSocket(c *gin.Context) {
	// Upgrade to WebSocket and forward to WebSocket service
	userID, _ := c.Get("user_id")
	email, _ := c.Get("email")

	wsURL := h.cfg.WebsocketServiceURL + "/ws?user_id=" + userID.(string) + "&email=" + email.(string)

	// In production, implement proper WebSocket proxy
	c.JSON(http.StatusOK, gin.H{
		"message": "WebSocket connection",
		"url":     wsURL,
	})
}
