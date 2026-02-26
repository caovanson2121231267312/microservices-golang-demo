package repository

import (
	"database/sql"

	"github.com/ecommerce/user-service/internal/models"
)

type AddressRepository struct {
	db *sql.DB
}

func NewAddressRepository(db *sql.DB) *AddressRepository {
	return &AddressRepository{db: db}
}

func (r *AddressRepository) Create(address *models.Address) error {
	// If this is default address, unset other default addresses
	if address.IsDefault {
		r.unsetDefaultAddresses(address.UserID)
	}

	query := `
		INSERT INTO addresses (user_id, street, city, state, country, postal_code, is_default, address_type)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		RETURNING id, created_at, updated_at`

	return r.db.QueryRow(
		query,
		address.UserID,
		address.Street,
		address.City,
		address.State,
		address.Country,
		address.PostalCode,
		address.IsDefault,
		address.AddressType,
	).Scan(&address.ID, &address.CreatedAt, &address.UpdatedAt)
}

func (r *AddressRepository) GetByID(id int) (*models.Address, error) {
	query := `
		SELECT id, user_id, street, city, state, country, postal_code, is_default, address_type, created_at, updated_at
		FROM addresses WHERE id = $1`

	address := &models.Address{}
	err := r.db.QueryRow(query, id).Scan(
		&address.ID,
		&address.UserID,
		&address.Street,
		&address.City,
		&address.State,
		&address.Country,
		&address.PostalCode,
		&address.IsDefault,
		&address.AddressType,
		&address.CreatedAt,
		&address.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return address, nil
}

func (r *AddressRepository) GetByUserID(userID int) ([]models.Address, error) {
	query := `
		SELECT id, user_id, street, city, state, country, postal_code, is_default, address_type, created_at, updated_at
		FROM addresses WHERE user_id = $1
		ORDER BY is_default DESC, created_at DESC`

	rows, err := r.db.Query(query, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var addresses []models.Address
	for rows.Next() {
		var address models.Address
		err := rows.Scan(
			&address.ID,
			&address.UserID,
			&address.Street,
			&address.City,
			&address.State,
			&address.Country,
			&address.PostalCode,
			&address.IsDefault,
			&address.AddressType,
			&address.CreatedAt,
			&address.UpdatedAt,
		)
		if err != nil {
			return nil, err
		}
		addresses = append(addresses, address)
	}

	return addresses, nil
}

func (r *AddressRepository) Update(address *models.Address) error {
	// If this is default address, unset other default addresses
	if address.IsDefault {
		r.unsetDefaultAddresses(address.UserID)
	}

	query := `
		UPDATE addresses
		SET street = $1, city = $2, state = $3, country = $4, postal_code = $5, is_default = $6, address_type = $7, updated_at = CURRENT_TIMESTAMP
		WHERE id = $8 AND user_id = $9`

	_, err := r.db.Exec(
		query,
		address.Street,
		address.City,
		address.State,
		address.Country,
		address.PostalCode,
		address.IsDefault,
		address.AddressType,
		address.ID,
		address.UserID,
	)
	return err
}

func (r *AddressRepository) Delete(id, userID int) error {
	query := `DELETE FROM addresses WHERE id = $1 AND user_id = $2`
	_, err := r.db.Exec(query, id, userID)
	return err
}

func (r *AddressRepository) unsetDefaultAddresses(userID int) {
	query := `UPDATE addresses SET is_default = false WHERE user_id = $1 AND is_default = true`
	r.db.Exec(query, userID)
}
