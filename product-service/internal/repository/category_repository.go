package repository

import (
	"database/sql"

	"github.com/ecommerce/product-service/internal/models"
)

type CategoryRepository struct {
	db *sql.DB
}

func NewCategoryRepository(db *sql.DB) *CategoryRepository {
	return &CategoryRepository{db: db}
}

func (r *CategoryRepository) Create(category *models.Category) error {
	query := `
		INSERT INTO categories (name, description, parent_id)
		VALUES ($1, $2, $3)
		RETURNING id, created_at, updated_at`

	return r.db.QueryRow(
		query,
		category.Name,
		category.Description,
		category.ParentID,
	).Scan(&category.ID, &category.CreatedAt, &category.UpdatedAt)
}

func (r *CategoryRepository) GetByID(id int) (*models.Category, error) {
	query := `
		SELECT id, name, description, parent_id, is_active, created_at, updated_at
		FROM categories WHERE id = $1`

	category := &models.Category{}
	err := r.db.QueryRow(query, id).Scan(
		&category.ID,
		&category.Name,
		&category.Description,
		&category.ParentID,
		&category.IsActive,
		&category.CreatedAt,
		&category.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return category, nil
}

func (r *CategoryRepository) GetAll() ([]models.Category, error) {
	query := `
		SELECT id, name, description, parent_id, is_active, created_at, updated_at
		FROM categories WHERE is_active = true
		ORDER BY name`

	rows, err := r.db.Query(query)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var categories []models.Category
	for rows.Next() {
		var category models.Category
		err := rows.Scan(
			&category.ID,
			&category.Name,
			&category.Description,
			&category.ParentID,
			&category.IsActive,
			&category.CreatedAt,
			&category.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		categories = append(categories, category)
	}

	return categories, nil
}

func (r *CategoryRepository) Update(category *models.Category) error {
	query := `
		UPDATE categories
		SET name = $1, description = $2, parent_id = $3, updated_at = CURRENT_TIMESTAMP
		WHERE id = $4`

	_, err := r.db.Exec(query, category.Name, category.Description, category.ParentID, category.ID)
	return err
}

func (r *CategoryRepository) Delete(id int) error {
	query := `UPDATE categories SET is_active = false WHERE id = $1`
	_, err := r.db.Exec(query, id)
	return err
}
