package handler

import (
	"net/http"
	"strconv"

	"github.com/ecommerce/order-service/internal/models"
	"github.com/ecommerce/order-service/internal/service"
	"github.com/gin-gonic/gin"
)

type Handler struct {
	orderService *service.OrderService
}

func NewHandler(orderService *service.OrderService) *Handler {
	return &Handler{orderService: orderService}
}

func (h *Handler) Start() error {
	r := gin.Default()

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy", "service": "order-service"})
	})

	api := r.Group("/api/orders")
	{
		api.POST("", h.handleCreateOrder)
		api.GET("", h.handleGetOrders)
		api.GET("/:id", h.handleGetOrder)
		api.PUT("/:id/cancel", h.handleCancelOrder)
		api.GET("/:id/track", h.handleTrackOrder)

		// Internal endpoints
		api.PUT("/:id/status", h.handleUpdateStatus)
	}

	return r.Run(":8083")
}

func (h *Handler) handleCreateOrder(c *gin.Context) {
	var req models.CreateOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	// Get user ID from header (set by API Gateway)
	userID, _ := strconv.Atoi(c.GetHeader("X-User-ID"))

	order, err := h.orderService.CreateOrder(userID, &req)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusCreated, order)
}

func (h *Handler) handleGetOrders(c *gin.Context) {
	userID, _ := strconv.Atoi(c.GetHeader("X-User-ID"))

	orders, err := h.orderService.GetOrdersByUser(userID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, orders)
}

func (h *Handler) handleGetOrder(c *gin.Context) {
	id, _ := strconv.Atoi(c.Param("id"))

	order, err := h.orderService.GetOrder(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
		return
	}

	c.JSON(http.StatusOK, order)
}

func (h *Handler) handleCancelOrder(c *gin.Context) {
	id, _ := strconv.Atoi(c.Param("id"))
	userID, _ := strconv.Atoi(c.GetHeader("X-User-ID"))

	var req models.CancelOrderRequest
	c.ShouldBindJSON(&req)

	order, err := h.orderService.CancelOrder(id, userID, req.Reason)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, order)
}

func (h *Handler) handleTrackOrder(c *gin.Context) {
	id, _ := strconv.Atoi(c.Param("id"))

	tracking, err := h.orderService.TrackOrder(id)
	if err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "order not found"})
		return
	}

	c.JSON(http.StatusOK, tracking)
}

func (h *Handler) handleUpdateStatus(c *gin.Context) {
	id, _ := strconv.Atoi(c.Param("id"))

	var req struct {
		Status string `json:"status" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}

	order, err := h.orderService.UpdateOrderStatus(id, req.Status)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, order)
}
