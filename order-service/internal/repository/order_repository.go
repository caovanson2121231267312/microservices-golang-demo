package repository

import (
	"database/sql"

	"github.com/ecommerce/order-service/internal/models"
)

type OrderRepository struct {
	db *sql.DB
}

func NewOrderRepository(db *sql.DB) *OrderRepository {
	return &OrderRepository{db: db}
}

func (r *OrderRepository) Create(order *models.Order) error {
	tx, err := r.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()

	query := `
		INSERT INTO orders (user_id, status, total_amount, shipping_address, shipping_city, shipping_country, notes)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING id, created_at, updated_at`

	err = tx.QueryRow(
		query,
		order.UserID,
		order.Status,
		order.TotalAmount,
		order.ShippingAddress,
		order.ShippingCity,
		order.ShippingCountry,
		order.Notes,
	).Scan(&order.ID, &order.CreatedAt, &order.UpdatedAt)
	if err != nil {
		return err
	}

	// Insert order items
	for i := range order.Items {
		item := &order.Items[i]
		itemQuery := `
			INSERT INTO order_items (order_id, product_id, product_name, product_sku, quantity, unit_price, subtotal)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			RETURNING id, created_at`

		err = tx.QueryRow(
			itemQuery,
			order.ID,
			item.ProductID,
			item.ProductName,
			item.ProductSKU,
			item.Quantity,
			item.UnitPrice,
			item.Subtotal,
		).Scan(&item.ID, &item.CreatedAt)
		if err != nil {
			return err
		}
	}

	// Insert initial status history
	statusQuery := `
		INSERT INTO order_status_history (order_id, status, notes)
		VALUES ($1, $2, $3)`
	_, err = tx.Exec(statusQuery, order.ID, order.Status, "Order created")
	if err != nil {
		return err
	}

	return tx.Commit()
}

func (r *OrderRepository) GetByID(id int) (*models.Order, error) {
	query := `
		SELECT id, user_id, status, total_amount, shipping_address, shipping_city, shipping_country, tracking_number, notes, created_at, updated_at
		FROM orders WHERE id = $1`

	order := &models.Order{}
	err := r.db.QueryRow(query, id).Scan(
		&order.ID,
		&order.UserID,
		&order.Status,
		&order.TotalAmount,
		&order.ShippingAddress,
		&order.ShippingCity,
		&order.ShippingCountry,
		&order.TrackingNumber,
		&order.Notes,
		&order.CreatedAt,
		&order.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}

	// Get order items
	itemsQuery := `
		SELECT id, order_id, product_id, product_name, product_sku, quantity, unit_price, subtotal, created_at
		FROM order_items WHERE order_id = $1`

	rows, err := r.db.Query(itemsQuery, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var item models.OrderItem
		err := rows.Scan(
			&item.ID,
			&item.OrderID,
			&item.ProductID,
			&item.ProductName,
			&item.ProductSKU,
			&item.Quantity,
			&item.UnitPrice,
			&item.Subtotal,
			&item.CreatedAt,
		)
		if err != nil {
			return nil, err
		}
		order.Items = append(order.Items, item)
	}

	return order, nil
}

func (r *OrderRepository) GetByUserID(userID int) ([]models.Order, error) {
	query := `
		SELECT id, user_id, status, total_amount, shipping_address, shipping_city, shipping_country, tracking_number, notes, created_at, updated_at
		FROM orders WHERE user_id = $1
		ORDER BY created_at DESC`

	rows, err := r.db.Query(query, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var orders []models.Order
	for rows.Next() {
		var order models.Order
		err := rows.Scan(
			&order.ID,
			&order.UserID,
			&order.Status,
			&order.TotalAmount,
			&order.ShippingAddress,
			&order.ShippingCity,
			&order.ShippingCountry,
			&order.TrackingNumber,
			&order.Notes,
			&order.CreatedAt,
			&order.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		orders = append(orders, order)
	}

	return orders, nil
}

func (r *OrderRepository) UpdateStatus(orderID int, status string, trackingNumber string) error {
	query := `
		UPDATE orders
		SET status = $1, tracking_number = $2, updated_at = CURRENT_TIMESTAMP
		WHERE id = $3`

	_, err := r.db.Exec(query, status, trackingNumber, orderID)
	if err != nil {
		return err
	}

	// Insert status history
	statusQuery := `
		INSERT INTO order_status_history (order_id, status, notes)
		VALUES ($1, $2, $3)`
	_, err = r.db.Exec(statusQuery, orderID, status, "Status updated")
	return err
}

func (r *OrderRepository) GetStatusHistory(orderID int) ([]models.OrderStatusHistory, error) {
	query := `
		SELECT id, order_id, status, notes, created_at
		FROM order_status_history WHERE order_id = $1
		ORDER BY created_at DESC`

	rows, err := r.db.Query(query, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var history []models.OrderStatusHistory
	for rows.Next() {
		var h models.OrderStatusHistory
		err := rows.Scan(&h.ID, &h.OrderID, &h.Status, &h.Notes, &h.CreatedAt)
		if err != nil {
			return nil, err
		}
		history = append(history, h)
	}

	return history, nil
}
