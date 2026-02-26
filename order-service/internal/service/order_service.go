package service

import (
	"fmt"
	"math/rand"

	"github.com/ecommerce/order-service/internal/config"
	"github.com/ecommerce/order-service/internal/kafka"
	"github.com/ecommerce/order-service/internal/models"
	"github.com/ecommerce/order-service/internal/repository"
)

type OrderService struct {
	orderRepo      *repository.OrderRepository
	orderItemRepo  *repository.OrderItemRepository
	producer       *kafka.Producer
	cfg            *config.Config
}

func NewOrderService(orderRepo *repository.OrderRepository, orderItemRepo *repository.OrderItemRepository, producer *kafka.Producer, cfg *config.Config) *OrderService {
	return &OrderService{
		orderRepo:     orderRepo,
		orderItemRepo: orderItemRepo,
		producer:      producer,
		cfg:           cfg,
	}
}

func (s *OrderService) CreateOrder(userID int, req *models.CreateOrderRequest) (*models.Order, error) {
	// Validate items
	if len(req.Items) == 0 {
		return nil, fmt.Errorf("order must have at least one item")
	}

	// Calculate total
	var totalAmount float64
	items := make([]models.OrderItem, len(req.Items))
	for i, itemReq := range req.Items {
		subtotal := itemReq.Price * float64(itemReq.Quantity)
		items[i] = models.OrderItem{
			ProductID:   itemReq.ProductID,
			ProductName:  itemReq.Name,
			ProductSKU:   itemReq.SKU,
			Quantity:     itemReq.Quantity,
			UnitPrice:    itemReq.Price,
			Subtotal:     subtotal,
		}
		totalAmount += subtotal
	}

	order := &models.Order{
		UserID:          userID,
		Status:          string(models.OrderStatusPending),
		TotalAmount:     totalAmount,
		ShippingAddress: req.ShippingAddress,
		ShippingCity:    req.ShippingCity,
		ShippingCountry: req.ShippingCountry,
		Notes:           req.Notes,
		Items:           items,
	}

	if order.ShippingCountry == "" {
		order.ShippingCountry = "Vietnam"
	}

	if err := s.orderRepo.Create(order); err != nil {
		return nil, err
	}

	// Publish order created event
	s.producer.PublishOrderCreated(kafka.OrderEvent{
		EventType: "order.created",
		OrderID:   order.ID,
		UserID:    userID,
		Data:      order,
	})

	return order, nil
}

func (s *OrderService) GetOrder(orderID int) (*models.Order, error) {
	return s.orderRepo.GetByID(orderID)
}

func (s *OrderService) GetOrdersByUser(userID int) ([]models.Order, error) {
	return s.orderRepo.GetByUserID(userID)
}

func (s *OrderService) CancelOrder(orderID int, userID int, reason string) (*models.Order, error) {
	order, err := s.orderRepo.GetByID(orderID)
	if err != nil {
		return nil, err
	}

	// Verify ownership
	if order.UserID != userID {
		return nil, fmt.Errorf("unauthorized")
	}

	// Check if order can be cancelled
	if order.Status == string(models.OrderStatusShipped) || order.Status == string(models.OrderStatusDelivered) {
		return nil, fmt.Errorf("cannot cancel order in status %s", order.Status)
	}

	// Update status
	if err := s.orderRepo.UpdateStatus(orderID, string(models.OrderStatusCancelled), ""); err != nil {
		return nil, err
	}

	order.Status = string(models.OrderStatusCancelled)

	// Publish order cancelled event
	s.producer.PublishOrderCancelled(kafka.OrderEvent{
		EventType: "order.cancelled",
		OrderID:   orderID,
		UserID:    userID,
		Data:      order,
	})

	return order, nil
}

func (s *OrderService) UpdateOrderStatus(orderID int, status string) (*models.Order, error) {
	order, err := s.orderRepo.GetByID(orderID)
	if err != nil {
		return nil, err
	}

	// Generate tracking number for shipped orders
	trackingNumber := ""
	if status == string(models.OrderStatusShipped) {
		trackingNumber = fmt.Sprintf("TRACK%d%d", orderID, rand.Intn(10000))
	}

	if err := s.orderRepo.UpdateStatus(orderID, status, trackingNumber); err != nil {
		return nil, err
	}

	order.Status = status
	order.TrackingNumber = trackingNumber

	// Publish order updated event
	s.producer.PublishOrderUpdated(kafka.OrderEvent{
		EventType: "order.updated",
		OrderID:   orderID,
		UserID:    order.UserID,
		Data:      order,
	})

	return order, nil
}

func (s *OrderService) TrackOrder(orderID int) (map[string]interface{}, error) {
	order, err := s.orderRepo.GetByID(orderID)
	if err != nil {
		return nil, err
	}

	history, err := s.orderRepo.GetStatusHistory(orderID)
	if err != nil {
		return nil, err
	}

	return map[string]interface{}{
		"order":        order,
		"status_history": history,
	}, nil
}
