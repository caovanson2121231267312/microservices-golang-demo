package handler

import (
	"net/http"
	"strconv"

	"github.com/ecommerce/notification-service/internal/models"
	"github.com/ecommerce/notification-service/internal/service"
	"github.com/gin-gonic/gin"
)

type Handler struct {
	notificationService *service.NotificationService
}

func NewHandler(notificationService *service.NotificationService) *Handler {
	return &Handler{notificationService: notificationService}
}

func (h *Handler) Start() error {
	r := gin.Default()

	r.GET("/health", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "healthy", "service": "notification-service"})
	})

	api := r.Group("/api/notifications")
	{
		api.GET("", h.handleGetNotifications)
		api.PUT("/:id/read", h.handleMarkRead)
		api.PUT("/read-all", h.handleMarkAllRead)
		api.GET("/unread-count", h.handleGetUnreadCount)
	}

	return r.Run(":8085")
}

func (h *Handler) handleGetNotifications(c *gin.Context) {
	userID, _ := strconv.Atoi(c.GetHeader("X-User-ID"))
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "50"))

	notifications, err := h.notificationService.GetNotifications(userID, limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, notifications)
}

func (h *Handler) handleMarkRead(c *gin.Context) {
	userID, _ := strconv.Atoi(c.GetHeader("X-User-ID"))
	notificationID, _ := strconv.Atoi(c.Param("id"))

	err := h.notificationService.MarkAsRead(notificationID, userID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "notification marked as read"})
}

func (h *Handler) handleMarkAllRead(c *gin.Context) {
	userID, _ := strconv.Atoi(c.GetHeader("X-User-ID"))

	err := h.notificationService.MarkAllAsRead(userID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"message": "all notifications marked as read"})
}

func (h *Handler) handleGetUnreadCount(c *gin.Context) {
	userID, _ := strconv.Atoi(c.GetHeader("X-User-ID"))

	count, err := h.notificationService.GetUnreadCount(userID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
		return
	}

	c.JSON(http.StatusOK, gin.H{"unread_count": count})
}
