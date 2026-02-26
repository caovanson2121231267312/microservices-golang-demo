package repository

import (
	"database/sql"
	"fmt"

	"github.com/ecommerce/product-service/internal/models"
)

type ProductRepository struct {
	db *sql.DB
}

func NewProductRepository(db *sql.DB) *ProductRepository {
	return &ProductRepository{db: db}
}

func (r *ProductRepository) Create(product *models.Product) error {
	query := `
		INSERT INTO products (name, description, price, category_id, inventory, sku, images, attributes)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, created_at, updated_at`

	return r.db.QueryRow(
		query,
		product.Name,
		product.Description,
		product.Price,
		product.CategoryID,
		product.Inventory,
		product.SKU,
		product.Images,
		product.Attributes,
	).Scan(&product.ID, &product.CreatedAt, &product.UpdatedAt)
}

func (r *ProductRepository) GetByID(id int) (*models.Product, error) {
	query := `
		SELECT id, name, description, price, category_id, inventory, sku, images, attributes, is_active, created_at, updated_at
		FROM products WHERE id = $1`

	product := &models.Product{}
	err := r.db.QueryRow(query, id).Scan(
		&product.ID,
		&product.Name,
		&product.Description,
		&product.Price,
		&product.CategoryID,
		&product.Inventory,
		&product.SKU,
		&product.Images,
		&product.Attributes,
		&product.IsActive,
		&product.CreatedAt,
		&product.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return product, nil
}

func (r *ProductRepository) Update(product *models.Product) error {
	query := `
		UPDATE products
		SET name = $1, description = $2, price = $3, category_id = $4, inventory = $5,
			sku = $6, images = $7, attributes = $8, is_active = $9, updated_at = CURRENT_TIMESTAMP
		WHERE id = $10`

	_, err := r.db.Exec(
		query,
		product.Name,
		product.Description,
		product.Price,
		product.CategoryID,
		product.Inventory,
		product.SKU,
		product.Images,
		product.Attributes,
		product.IsActive,
		product.ID,
	)
	return err
}

func (r *ProductRepository) Delete(id int) error {
	query := `UPDATE products SET is_active = false WHERE id = $1`
	_, err := r.db.Exec(query, id)
	return err
}

func (r *ProductRepository) List(filter *models.ProductFilter) ([]models.Product, int, error) {
	baseQuery := `FROM products WHERE is_active = true`
	var args []interface{}
	argCount := 0

	if filter.CategoryID != nil {
		argCount++
		baseQuery += fmt.Sprintf(" AND category_id = $%d", argCount)
		args = append(args, *filter.CategoryID)
	}

	if filter.MinPrice != nil {
		argCount++
		baseQuery += fmt.Sprintf(" AND price >= $%d", argCount)
		args = append(args, *filter.MinPrice)
	}

	if filter.MaxPrice != nil {
		argCount++
		baseQuery += fmt.Sprintf(" AND price <= $%d", argCount)
		args = append(args, *filter.MaxPrice)
	}

	if filter.Search != "" {
		argCount++
		baseQuery += fmt.Sprintf(" AND (name ILIKE $%d OR description ILIKE $%d)", argCount, argCount)
		args = append(args, "%"+filter.Search+"%")
	}

	// Count total
	countQuery := "SELECT COUNT(*) " + baseQuery
	var total int
	if err := r.db.QueryRow(countQuery, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	// Pagination
	if filter.Page < 1 {
		filter.Page = 1
	}
	if filter.Limit < 1 || filter.Limit > 100 {
		filter.Limit = 20
	}

	offset := (filter.Page - 1) * filter.Limit
	argCount++
	baseQuery += fmt.Sprintf(" ORDER BY created_at DESC LIMIT $%d OFFSET $%d", argCount, argCount+1)
	args = append(args, filter.Limit, offset)

	selectQuery := "SELECT id, name, description, price, category_id, inventory, sku, images, attributes, is_active, created_at, updated_at " + baseQuery

	rows, err := r.db.Query(selectQuery, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	var products []models.Product
	for rows.Next() {
		var product models.Product
		err := rows.Scan(
			&product.ID,
			&product.Name,
			&product.Description,
			&product.Price,
			&product.CategoryID,
			&product.Inventory,
			&product.SKU,
			&product.Images,
			&product.Attributes,
			&product.IsActive,
			&product.CreatedAt,
			&product.UpdatedAt,
		)
		if err != nil {
			return nil, 0, err
		}
		products = append(products, product)
	}

	return products, total, nil
}

func (r *ProductRepository) UpdateInventory(id int, quantity int) error {
	query := `UPDATE products SET inventory = inventory + $1, updated_at = CURRENT_TIMESTAMP WHERE id = $2`
	_, err := r.db.Exec(query, quantity, id)
	return err
}
