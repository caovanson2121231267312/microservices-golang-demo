package models

import (
	"encoding/json"
	"time"
)

type Category struct {
	ID          int       `json:"id"`
	Name        string    `json:"name"`
	Description string    `json:"description"`
	ParentID    *int      `json:"parent_id"`
	IsActive    bool      `json:"is_active"`
	CreatedAt   time.Time `json:"created_at"`
	UpdatedAt   time.Time `json:"updated_at"`
}

type Product struct {
	ID          int             `json:"id"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Price       float64         `json:"price"`
	CategoryID  int             `json:"category_id"`
	Inventory   int             `json:"inventory"`
	SKU         string          `json:"sku"`
	Images      json.RawMessage `json:"images"`
	Attributes  json.RawMessage `json:"attributes"`
	IsActive    bool            `json:"is_active"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

type ProductVariant struct {
	ID         int             `json:"id"`
	ProductID  int             `json:"product_id"`
	Name       string          `json:"name"`
	SKU        string          `json:"sku"`
	Price      float64         `json:"price"`
	Inventory  int             `json:"inventory"`
	Attributes json.RawMessage `json:"attributes"`
	IsActive   bool            `json:"is_active"`
	CreatedAt  time.Time       `json:"created_at"`
	UpdatedAt  time.Time       `json:"updated_at"`
}

// Request DTOs
type CreateProductRequest struct {
	Name        string          `json:"name" binding:"required"`
	Description string          `json:"description"`
	Price       float64         `json:"price" binding:"required,gt=0"`
	CategoryID  int             `json:"category_id" binding:"required"`
	Inventory   int             `json:"inventory"`
	SKU         string          `json:"sku"`
	Images      json.RawMessage `json:"images"`
	Attributes  json.RawMessage `json:"attributes"`
}

type UpdateProductRequest struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Price       float64         `json:"price"`
	CategoryID  int             `json:"category_id"`
	Inventory   int             `json:"inventory"`
	SKU         string          `json:"sku"`
	Images      json.RawMessage `json:"images"`
	Attributes  json.RawMessage `json:"attributes"`
	IsActive    bool            `json:"is_active"`
}

type CreateCategoryRequest struct {
	Name        string `json:"name" binding:"required"`
	Description string `json:"description"`
	ParentID    *int   `json:"parent_id"`
}

type ProductFilter struct {
	CategoryID *int     `form:"category_id"`
	MinPrice   *float64 `form:"min_price"`
	MaxPrice   *float64 `form:"max_price"`
	Search     string   `form:"search"`
	Page       int      `form:"page"`
	Limit      int      `form:"limit"`
}
