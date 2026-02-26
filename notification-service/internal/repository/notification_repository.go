package repository

import (
	"database/sql"

	"github.com/ecommerce/notification-service/internal/models"
)

type NotificationRepository struct {
	db *sql.DB
}

func NewNotificationRepository(db *sql.DB) *NotificationRepository {
	return &NotificationRepository{db: db}
}

func (r *NotificationRepository) Create(notification *models.Notification) error {
	query := `
		INSERT INTO notifications (user_id, type, title, body, data)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING id, created_at`

	return r.db.QueryRow(
		query,
		notification.UserID,
		notification.Type,
		notification.Title,
		notification.Body,
		notification.Data,
	).Scan(&notification.ID, &notification.CreatedAt)
}

func (r *NotificationRepository) GetByUserID(userID int, limit int) ([]models.Notification, error) {
	query := `
		SELECT id, user_id, type, title, body, data, read, read_at, created_at
		FROM notifications WHERE user_id = $1
		ORDER BY created_at DESC LIMIT $2`

	rows, err := r.db.Query(query, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var notifications []models.Notification
	for rows.Next() {
		var n models.Notification
		err := rows.Scan(
			&n.ID,
			&n.UserID,
			&n.Type,
			&n.Title,
			&n.Body,
			&n.Data,
			&n.Read,
			&n.ReadAt,
			&n.CreatedAt,
		)
		if err != nil {
			return nil, err
		}
		notifications = append(notifications, n)
	}

	return notifications, nil
}

func (r *NotificationRepository) MarkAsRead(id, userID int) error {
	query := `
		UPDATE notifications
		SET read = true, read_at = CURRENT_TIMESTAMP
		WHERE id = $1 AND user_id = $2`

	_, err := r.db.Exec(query, id, userID)
	return err
}

func (r *NotificationRepository) MarkAllAsRead(userID int) error {
	query := `
		UPDATE notifications
		SET read = true, read_at = CURRENT_TIMESTAMP
		WHERE user_id = $1 AND read = false`

	_, err := r.db.Exec(query, userID)
	return err
}

func (r *NotificationRepository) GetUnreadCount(userID int) (int, error) {
	query := `SELECT COUNT(*) FROM notifications WHERE user_id = $1 AND read = false`

	var count int
	err := r.db.QueryRow(query, userID).Scan(&count)
	return count, err
}
