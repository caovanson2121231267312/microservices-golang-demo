package service

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/ecommerce/notification-service/internal/config"
	"github.com/ecommerce/notification-service/internal/kafka"
	"github.com/ecommerce/notification-service/internal/models"
	"github.com/ecommerce/notification-service/internal/repository"
)

type NotificationService struct {
	notificationRepo *repository.NotificationRepository
	consumer         *kafka.Consumer
	cfg              *config.Config
}

func NewNotificationService(notificationRepo *repository.NotificationRepository, consumer *kafka.Consumer, cfg *config.Config) *NotificationService {
	return &NotificationService{
		notificationRepo: notificationRepo,
		consumer:         consumer,
		cfg:              cfg,
	}
}

func (s *NotificationService) StartConsuming() {
	log.Println("Starting Kafka consumer for notifications...")

	ctx := context.Background()
	for {
		event, err := s.consumer.Read(ctx)
		if err != nil {
			log.Printf("Error reading from Kafka: %v", err)
			continue
		}

		s.processEvent(event)
	}
}

func (s *NotificationService) processEvent(event map[string]interface{}) {
	eventType, ok := event["event_type"].(string)
	if !ok {
		log.Println("Invalid event: missing event_type")
		return
	}

	switch eventType {
	case "order.created":
		s.handleOrderCreated(event)
	case "order.updated":
		s.handleOrderUpdated(event)
	case "order.cancelled":
		s.handleOrderCancelled(event)
	case "payment.completed":
		s.handlePaymentCompleted(event)
	case "payment.failed":
		s.handlePaymentFailed(event)
	case "user.created":
		s.handleUserCreated(event)
	default:
		log.Printf("Unknown event type: %s", eventType)
	}
}

func (s *NotificationService) handleOrderCreated(event map[string]interface{}) {
	data, _ := json.Marshal(event)
	var orderData map[string]interface{}
	json.Unmarshal(data, &orderData)

	notification := &models.Notification{
		UserID: int(event["user_id"].(float64)),
		Type:   "order_created",
		Title:  "Order Created",
		Body:   "Your order has been successfully created.",
		Data:   data,
	}

	s.notificationRepo.Create(notification)
	log.Printf("Created notification for user %d: Order created", notification.UserID)
}

func (s *NotificationService) handleOrderUpdated(event map[string]interface{}) {
	data, _ := json.Marshal(event)

	notification := &models.Notification{
		UserID: int(event["user_id"].(float64)),
		Type:   "order_updated",
		Title:  "Order Status Updated",
		Body:   "Your order status has been updated.",
		Data:   data,
	}

	s.notificationRepo.Create(notification)
}

func (s *NotificationService) handleOrderCancelled(event map[string]interface{}) {
	data, _ := json.Marshal(event)

	notification := &models.Notification{
		UserID: int(event["user_id"].(float64)),
		Type:   "order_cancelled",
		Title:  "Order Cancelled",
		Body:   "Your order has been cancelled.",
		Data:   data,
	}

	s.notificationRepo.Create(notification)
}

func (s *NotificationService) handlePaymentCompleted(event map[string]interface{}) {
	data, _ := json.Marshal(event)

	notification := &models.Notification{
		UserID: int(event["user_id"].(float64)),
		Type:   "payment_completed",
		Title:  "Payment Successful",
		Body:   "Your payment has been processed successfully.",
		Data:   data,
	}

	s.notificationRepo.Create(notification)
}

func (s *NotificationService) handlePaymentFailed(event map[string]interface{}) {
	data, _ := json.Marshal(event)

	notification := &models.Notification{
		UserID: int(event["user_id"].(float64)),
		Type:   "payment_failed",
		Title:  "Payment Failed",
		Body:   "Your payment could not be processed. Please try again.",
		Data:   data,
	}

	s.notificationRepo.Create(notification)
}

func (s *NotificationService) handleUserCreated(event map[string]interface{}) {
	email, _ := event["email"].(string)

	notification := &models.Notification{
		UserID: int(event["user_id"].(float64)),
		Type:   "welcome",
		Title:  "Welcome!",
		Body:   fmt.Sprintf("Welcome to our platform, %s!", email),
	}

	s.notificationRepo.Create(notification)
}

func (s *NotificationService) GetNotifications(userID int, limit int) ([]models.Notification, error) {
	if limit <= 0 {
		limit = 50
	}
	return s.notificationRepo.GetByUserID(userID, limit)
}

func (s *NotificationService) MarkAsRead(notificationID, userID int) error {
	return s.notificationRepo.MarkAsRead(notificationID, userID)
}

func (s *NotificationService) MarkAllAsRead(userID int) error {
	return s.notificationRepo.MarkAllAsRead(userID)
}

func (s *NotificationService) GetUnreadCount(userID int) (int, error) {
	return s.notificationRepo.GetUnreadCount(userID)
}

// Email sending (mock implementation)
func (s *NotificationService) SendEmail(to, subject, body string) error {
	log.Printf("Sending email to %s: %s", to, subject)
	// In production, implement actual SMTP sending
	return nil
}

// SMS sending (mock implementation)
func (s *NotificationService) SendSMS(phone, message string) error {
	log.Printf("Sending SMS to %s: %s", phone, message)
	// In production, implement actual SMS sending (Twilio, etc.)
	return nil
}

// Push notification (mock implementation)
func (s *NotificationService) SendPushNotification(userID int, title, body string) error {
	log.Printf("Sending push notification to user %d: %s", userID, title)
	// In production, implement FCM or similar
	return nil
}
