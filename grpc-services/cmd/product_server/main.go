package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"

	"github.com/ecommerce/grpc-services/pkg/ecommerce"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// ProductServiceServer implements the ProductService gRPC service
type ProductServiceServer struct {
	ecommerce.UnimplementedProductServiceServer
	products    map[int64]*ecommerce.Product
	inventory   map[int64]int32 // productID -> quantity
	mu          sync.RWMutex
	nextProductID int64
	reservations map[string]*ecommerce.InventoryReservation // reservationID -> reservation
}

func NewProductServiceServer() *ProductServiceServer {
	return &ProductServiceServer{
		products:     make(map[int64]*ecommerce.Product),
		inventory:    make(map[int64]int32),
		nextProductID: 1,
		reservations: make(map[string]*ecommerce.InventoryReservation),
	}
}

func (s *ProductServiceServer) CreateProduct(ctx context.Context, req *ecommerce.CreateProductRequest) (*ecommerce.Product, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	product := &ecommerce.Product{
		Id:          s.nextProductID,
		Name:        req.Name,
		Description: req.Description,
		Price:       req.Price,
		CategoryId:  req.CategoryId,
		Inventory:   req.Inventory,
		Sku:         req.Sku,
		Images:      req.Images,
		Attributes:  req.Attributes,
		IsActive:    true,
		CreatedAt:   timestamppb.Now(),
		UpdatedAt:   timestamppb.Now(),
	}

	s.products[s.nextProductID] = product
	s.inventory[s.nextProductID] = req.Inventory
	s.nextProductID++

	log.Printf("[gRPC] Created product: %d - %s", product.Id, product.Name)
	return product, nil
}

func (s *ProductServiceServer) GetProduct(ctx context.Context, req *ecommerce.GetProductRequest) (*ecommerce.Product, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	product, ok := s.products[req.Id]
	if !ok {
		return nil, fmt.Errorf("product not found: %d", req.Id)
	}

	return product, nil
}

func (s *ProductServiceServer) UpdateProduct(ctx context.Context, req *ecommerce.UpdateProductRequest) (*ecommerce.Product, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	product, ok := s.products[req.Id]
	if !ok {
		return nil, fmt.Errorf("product not found: %d", req.Id)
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
	product.Inventory = req.Inventory
	product.IsActive = req.IsActive
	product.UpdatedAt = timestamppb.Now()

	log.Printf("[gRPC] Updated product: %d", product.Id)
	return product, nil
}

func (s *ProductServiceServer) DeleteProduct(ctx context.Context, req *ecommerce.DeleteProductRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.products[req.Id]; !ok {
		return fmt.Errorf("product not found: %d", req.Id)
	}

	delete(s.products, req.Id)
	log.Printf("[gRPC] Deleted product: %d", req.Id)

	return nil
}

func (s *ProductServiceServer) ListProducts(ctx context.Context, req *ecommerce.ListProductsRequest) (*ecommerce.ListProductsResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var products []*ecommerce.Product
	for _, p := range s.products {
		// Filter by category
		if req.CategoryId > 0 && p.CategoryId != req.CategoryId {
			continue
		}
		// Filter by price range
		if req.MinPrice > 0 && p.Price < req.MinPrice {
			continue
		}
		if req.MaxPrice > 0 && p.Price > req.MaxPrice {
			continue
		}
		products = append(products, p)
	}

	return &ecommerce.ListProductsResponse{
		Products: products,
		Total:   int32(len(products)),
		Page:    req.Page,
		Limit:   req.Limit,
	}, nil
}

func (s *ProductServiceServer) SearchProducts(ctx context.Context, req *ecommerce.SearchProductsRequest) (*ecommerce.SearchProductsResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var products []*ecommerce.Product
	for _, p := range s.products {
		// Simple search - check name and description
		if contains(p.Name, req.Query) || contains(p.Description, req.Query) {
			products = append(products, p)
			if int32(len(products)) >= req.Limit {
				break
			}
		}
	}

	return &ecommerce.SearchProductsResponse{
		Products: products,
		Total:    int32(len(products)),
	}, nil
}

func (s *ProductServiceServer) UpdateInventory(ctx context.Context, req *ecommerce.UpdateInventoryRequest) (*ecommerce.InventoryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	prevInventory := s.inventory[req.ProductId]
	s.inventory[req.ProductId] += req.Quantity

	product := s.products[req.ProductId]
	if product != nil {
		product.Inventory = s.inventory[req.ProductId]
		product.UpdatedAt = timestamppb.Now()
	}

	log.Printf("[gRPC] Inventory update: Product %d, Previous: %d, Current: %d",
		req.ProductId, prevInventory, s.inventory[req.ProductId])

	return &ecommerce.InventoryResponse{
		ProductId:         req.ProductId,
		PreviousInventory: prevInventory,
		CurrentInventory:  s.inventory[req.ProductId],
		Success:           true,
		Message:           "Inventory updated successfully",
	}, nil
}

func (s *ProductServiceServer) ReserveInventory(ctx context.Context, req *ecommerce.ReserveInventoryRequest) (*ecommerce.ReserveInventoryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	var reservations []*ecommerce.InventoryReservation

	for _, item := range req.Items {
		available := s.inventory[item.ProductId]
		if available < item.Quantity {
			return &ecommerce.ReserveInventoryResponse{
				Success: false,
				OrderId: req.OrderId,
				Message: fmt.Sprintf("Insufficient inventory for product %d", item.ProductId),
			}, nil
		}

		// Reserve inventory
		s.inventory[item.ProductId] -= item.Quantity

		reservation := &ecommerce.InventoryReservation{
			ProductId:       item.ProductId,
			Quantity:        item.Quantity,
			ReservationId:   fmt.Sprintf("res_%d_%d", item.ProductId, item.Quantity),
		}
		reservations = append(reservations, reservation)

		// Update product
		if product := s.products[item.ProductId]; product != nil {
			product.Inventory = s.inventory[item.ProductId]
		}

		log.Printf("[gRPC] Reserved %d of product %d for order %s",
			item.Quantity, item.ProductId, req.OrderId)
	}

	return &ecommerce.ReserveInventoryResponse{
		Success:     true,
		OrderId:     req.OrderId,
		Reservations: reservations,
		Message:     "Inventory reserved successfully",
	}, nil
}

// Server streaming - stream product updates based on filter
func (s *ProductServiceServer) StreamProductUpdates(req *ecommerce.ProductFilter, stream ecommerce.ProductService_StreamProductUpdatesServer) error {
	log.Printf("[gRPC] Client subscribed to product updates with filter: category=%d", req.CategoryId)

	// Send initial products
	s.mu.RLock()
	for _, product := range s.products {
		// Apply filter
		if req.CategoryId > 0 && product.CategoryId != req.CategoryId {
			continue
		}

		event := &ecommerce.ProductEvent{
			EventType: "product.created",
			Product:   product,
			Timestamp: timestamppb.Now(),
		}

		if err := stream.Send(event); err != nil {
			s.mu.RUnlock()
			return err
		}
	}
	s.mu.RUnlock()

	// Simulate periodic updates
	for i := 0; i < 5; i++ {
		s.mu.RLock()
		product := &ecommerce.Product{
			Id:       int64(i + 100),
			Name:     fmt.Sprintf("Stream Product %d", i+1),
			Price:    99.99 + float64(i)*10,
			CategoryId: req.CategoryId,
		}
		s.mu.RUnlock()

		event := &ecommerce.ProductEvent{
			EventType: "product.updated",
			Product:   product,
			Timestamp: timestamppb.Now(),
		}

		if err := stream.Send(event); err != nil {
			return err
		}

		log.Printf("[gRPC] Sent product update: %s", product.Name)
	}

	return nil
}

func main() {
	lis, err := net.Listen("tcp", ":50052")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	ecommerce.RegisterProductServiceServer(grpcServer, NewProductServiceServer())

	log.Println("gRPC Product Service starting on :50052")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}

// Helper function
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && containsHelper(s, substr))
}

func containsHelper(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
