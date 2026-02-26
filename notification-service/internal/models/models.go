package models

import (
	"encoding/json"
	"time"
)

type Notification struct {
	ID        int             `json:"id"`
	UserID    int             `json:"user_id"`
	Type      string          `json:"type"`
	Title     string          `json:"title"`
	Body      string          `json:"body"`
	Data      json.RawMessage `json:"data"`
	Read      bool            `json:"read"`
	ReadAt    *time.Time     `json:"read_at"`
	CreatedAt time.Time      `json:"created_at"`
}

type NotificationPreference struct {
	ID             int       `json:"id"`
	UserID         int       `json:"user_id"`
	EmailEnabled   bool      `json:"email_enabled"`
	SMSEnabled    bool      `json:"sms_enabled"`
	PushEnabled   bool      `json:"push_enabled"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

type NotificationTemplate struct {
	ID        int       `json:"id"`
	Type      string    `json:"type"`
	Subject   string    `json:"subject"`
	Body      string    `json:"body"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

type CreateNotificationRequest struct {
	UserID int             `json:"user_id"`
	Type   string          `json:"type" binding:"required"`
	Title  string          `json:"title" binding:"required"`
	Body   string          `json:"body"`
	Data   json.RawMessage `json:"data"`
}
