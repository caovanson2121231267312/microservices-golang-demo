package models

import "time"

type OrderStatus string

const (
	OrderStatusPending   OrderStatus = "pending"
	OrderStatusPaid      OrderStatus = "paid"
	OrderStatusShipped   OrderStatus = "shipped"
	OrderStatusDelivered OrderStatus = "delivered"
	OrderStatusCancelled OrderStatus = "cancelled"
	OrderStatusRefunded  OrderStatus = "refunded"
)

type Order struct {
	ID              int       `json:"id"`
	UserID          int       `json:"user_id"`
	Status          string    `json:"status"`
	TotalAmount     float64   `json:"total_amount"`
	ShippingAddress string    `json:"shipping_address"`
	ShippingCity    string    `json:"shipping_city"`
	ShippingCountry string    `json:"shipping_country"`
	TrackingNumber  string    `json:"tracking_number"`
	Notes           string    `json:"notes"`
	Items           []OrderItem `json:"items"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}

type OrderItem struct {
	ID           int     `json:"id"`
	OrderID      int     `json:"order_id"`
	ProductID    int     `json:"product_id"`
	ProductName  string  `json:"product_name"`
	ProductSKU   string  `json:"product_sku"`
	Quantity     int     `json:"quantity"`
	UnitPrice    float64 `json:"unit_price"`
	Subtotal     float64 `json:"subtotal"`
	CreatedAt    time.Time `json:"created_at"`
}

type OrderStatusHistory struct {
	ID        int       `json:"id"`
	OrderID  int       `json:"order_id"`
	Status   string    `json:"status"`
	Notes    string    `json:"notes"`
	CreatedAt time.Time `json:"created_at"`
}

// Request DTOs
type CreateOrderRequest struct {
	Items      []OrderItemRequest `json:"items" binding:"required,min=1"`
	ShippingAddress string        `json:"shipping_address" binding:"required"`
	ShippingCity    string        `json:"shipping_city" binding:"required"`
	ShippingCountry string        `json:"shipping_country"`
	Notes           string        `json:"notes"`
}

type OrderItemRequest struct {
	ProductID int     `json:"product_id" binding:"required"`
	Quantity  int     `json:"quantity" binding:"required,min=1"`
	Price     float64 `json:"price" binding:"required,gt=0"`
	Name      string  `json:"name"`
	SKU       string  `json:"sku"`
}

type CancelOrderRequest struct {
	Reason string `json:"reason"`
}
