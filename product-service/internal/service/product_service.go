package service

import (
	"encoding/json"

	"github.com/ecommerce/product-service/internal/kafka"
	"github.com/ecommerce/product-service/internal/models"
	"github.com/ecommerce/product-service/internal/repository"
)

type ProductService struct {
	productRepo  *repository.ProductRepository
	categoryRepo *repository.CategoryRepository
	producer     *kafka.Producer
}

func NewProductService(productRepo *repository.ProductRepository, categoryRepo *repository.CategoryRepository, producer *kafka.Producer) *ProductService {
	return &ProductService{
		productRepo:  productRepo,
		categoryRepo: categoryRepo,
		producer:     producer,
	}
}

func (s *ProductService) CreateProduct(req *models.CreateProductRequest) (*models.Product, error) {
	product := &models.Product{
		Name:        req.Name,
		Description: req.Description,
		Price:       req.Price,
		CategoryID:  req.CategoryID,
		Inventory:   req.Inventory,
		SKU:         req.SKU,
		Images:      req.Images,
		Attributes:  req.Attributes,
		IsActive:    true,
	}

	if product.Images == nil {
		product.Images, _ = json.Marshal([]string{})
	}
	if product.Attributes == nil {
		product.Attributes, _ = json.Marshal(map[string]interface{}{})
	}

	if err := s.productRepo.Create(product); err != nil {
		return nil, err
	}

	// Publish product created event
	s.producer.PublishProductCreated(kafka.ProductEvent{
		EventType:  "product.created",
		ProductID:  product.ID,
		Data:       product,
	})

	// Check if out of stock
	if product.Inventory == 0 {
		s.producer.PublishOutOfStock(kafka.ProductEvent{
			EventType:  "product.out-of-stock",
			ProductID:  product.ID,
			Data:       product,
		})
	}

	return product, nil
}

func (s *ProductService) GetProduct(id int) (*models.Product, error) {
	return s.productRepo.GetByID(id)
}

func (s *ProductService) UpdateProduct(id int, req *models.UpdateProductRequest) (*models.Product, error) {
	product, err := s.productRepo.GetByID(id)
	if err != nil {
		return nil, err
	}

	if req.Name != "" {
		product.Name = req.Name
	}
	if req.Description != "" {
		product.Description = req.Description
	}
	if req.Price > 0 {
		product.Price = req.Price
	}
	if req.CategoryID > 0 {
		product.CategoryID = req.CategoryID
	}
	if req.Inventory != 0 {
		oldInventory := product.Inventory
		product.Inventory = req.Inventory

		// Check if product went out of stock
		if oldInventory > 0 && product.Inventory == 0 {
			s.producer.PublishOutOfStock(kafka.ProductEvent{
				EventType:  "product.out-of-stock",
				ProductID:  product.ID,
				Data:       product,
			})
		}
	}
	if req.SKU != "" {
		product.SKU = req.SKU
	}
	if req.Images != nil {
		product.Images = req.Images
	}
	if req.Attributes != nil {
		product.Attributes = req.Attributes
	}

	if err := s.productRepo.Update(product); err != nil {
		return nil, err
	}

	s.producer.PublishProductUpdated(kafka.ProductEvent{
		EventType:  "product.updated",
		ProductID:  product.ID,
		Data:       product,
	})

	return product, nil
}

func (s *ProductService) DeleteProduct(id int) error {
	return s.productRepo.Delete(id)
}

func (s *ProductService) ListProducts(filter *models.ProductFilter) ([]models.Product, int, error) {
	return s.productRepo.List(filter)
}

func (s *ProductService) SearchProducts(query string) ([]models.Product, error) {
	filter := &models.ProductFilter{
		Search: query,
		Page:   1,
		Limit:  20,
	}
	products, _, err := s.productRepo.List(filter)
	return products, err
}

func (s *ProductService) GetCategories() ([]models.Category, error) {
	return s.categoryRepo.GetAll()
}

func (s *ProductService) GetCategory(id int) (*models.Category, error) {
	return s.categoryRepo.GetByID(id)
}

func (s *ProductService) CreateCategory(req *models.CreateCategoryRequest) (*models.Category, error) {
	category := &models.Category{
		Name:        req.Name,
		Description: req.Description,
		ParentID:    req.ParentID,
		IsActive:    true,
	}

	if err := s.categoryRepo.Create(category); err != nil {
		return nil, err
	}

	return category, nil
}

func (s *ProductService) UpdateInventory(productID int, quantity int) error {
	product, err := s.productRepo.GetByID(productID)
	if err != nil {
		return err
	}

	oldInventory := product.Inventory
	if err := s.productRepo.UpdateInventory(productID, quantity); err != nil {
		return err
	}

	// Check if went out of stock
	if oldInventory > 0 && (oldInventory+quantity) <= 0 {
		s.producer.PublishOutOfStock(kafka.ProductEvent{
			EventType:  "product.out-of-stock",
			ProductID:  productID,
			Data:       product,
		})
	}

	return nil
}
