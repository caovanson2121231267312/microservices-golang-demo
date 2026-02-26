package service

import (
	"database/sql"
	"errors"
	"time"

	"github.com/ecommerce/user-service/internal/kafka"
	"github.com/ecommerce/user-service/internal/models"
	"github.com/ecommerce/user-service/internal/repository"
	"golang.org/x/crypto/bcrypt"
)

type UserService struct {
	userRepo    *repository.UserRepository
	addressRepo *repository.AddressRepository
	producer    *kafka.Producer
	jwtSecret   string
}

func NewUserService(userRepo *repository.UserRepository, addressRepo *repository.AddressRepository, producer *kafka.Producer, jwtSecret string) *UserService {
	return &UserService{
		userRepo:    userRepo,
		addressRepo: addressRepo,
		producer:    producer,
		jwtSecret:   jwtSecret,
	}
}

func (s *UserService) Register(req *models.RegisterRequest) (*models.User, error) {
	// Check if user already exists
	existingUser, err := s.userRepo.GetByEmail(req.Email)
	if err == nil && existingUser != nil {
		return nil, errors.New("email already registered")
	}

	// Hash password
	hashedPassword, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)
	if err != nil {
		return nil, err
	}

	// Create user
	user := &models.User{
		Email:        req.Email,
		PasswordHash: string(hashedPassword),
		Name:         req.Name,
		Phone:        req.Phone,
		Role:         "customer",
		IsActive:     true,
	}

	if err := s.userRepo.Create(user); err != nil {
		return nil, err
	}

	// Publish user created event
	s.producer.PublishUserCreated(kafka.UserEvent{
		EventType: "user.created",
		UserID:    user.ID,
		Email:     user.Email,
		Data:      user,
	})

	return user, nil
}

func (s *UserService) Login(req *models.LoginRequest, ipAddress, userAgent string) (*models.LoginResponse, error) {
	// Find user
	user, err := s.userRepo.GetByEmail(req.Email)
	if err != nil {
		if err == sql.ErrNoRows {
			s.userRepo.SaveLoginHistory(0, ipAddress, userAgent, false)
			return nil, errors.New("invalid credentials")
		}
		return nil, err
	}

	// Check password
	if err := bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(req.Password)); err != nil {
		s.userRepo.SaveLoginHistory(user.ID, ipAddress, userAgent, false)
		return nil, errors.New("invalid credentials")
	}

	// Check if user is active
	if !user.IsActive {
		s.userRepo.SaveLoginHistory(user.ID, ipAddress, userAgent, false)
		return nil, errors.New("account is disabled")
	}

	// Save login history
	s.userRepo.SaveLoginHistory(user.ID, ipAddress, userAgent, true)

	// Generate tokens (simplified - in production use proper JWT library)
	accessToken := generateToken(user.ID, user.Email, user.Role, s.jwtSecret, 24*time.Hour)
	refreshToken := generateToken(user.ID, user.Email, user.Role, s.jwtSecret, 7*24*time.Hour)

	// Save refresh token
	expiresAt := time.Now().Add(7 * 24 * time.Hour)
	s.userRepo.SaveRefreshToken(user.ID, refreshToken, expiresAt)

	return &models.LoginResponse{
		AccessToken:  accessToken,
		RefreshToken: refreshToken,
		User:         *user,
	}, nil
}

func (s *UserService) RefreshToken(token string) (*models.LoginResponse, error) {
	// Validate refresh token
	claims, err := validateToken(token, s.jwtSecret)
	if err != nil {
		return nil, errors.New("invalid refresh token")
	}

	// Check if token exists in database
	rt, err := s.userRepo.GetRefreshToken(token)
	if err != nil {
		return nil, errors.New("refresh token not found")
	}

	// Check if token is expired
	if time.Now().After(rt.ExpiresAt) {
		return nil, errors.New("refresh token expired")
	}

	// Get user
	user, err := s.userRepo.GetByID(claims.UserID)
	if err != nil {
		return nil, err
	}

	// Generate new tokens
	accessToken := generateToken(user.ID, user.Email, user.Role, s.jwtSecret, 24*time.Hour)
	newRefreshToken := generateToken(user.ID, user.Email, user.Role, s.jwtSecret, 7*24*time.Hour)

	// Delete old refresh token and save new one
	s.userRepo.DeleteRefreshToken(token)
	expiresAt := time.Now().Add(7 * 24 * time.Hour)
	s.userRepo.SaveRefreshToken(user.ID, newRefreshToken, expiresAt)

	return &models.LoginResponse{
		AccessToken:  accessToken,
		RefreshToken: newRefreshToken,
		User:         *user,
	}, nil
}

func (s *UserService) GetProfile(userID int) (*models.User, error) {
	return s.userRepo.GetByID(userID)
}

func (s *UserService) UpdateProfile(userID int, req *models.UpdateProfileRequest) (*models.User, error) {
	user, err := s.userRepo.GetByID(userID)
	if err != nil {
		return nil, err
	}

	if req.Name != "" {
		user.Name = req.Name
	}
	if req.Phone != "" {
		user.Phone = req.Phone
	}

	if err := s.userRepo.Update(user); err != nil {
		return nil, err
	}

	// Publish user updated event
	s.producer.PublishUserUpdated(kafka.UserEvent{
		EventType: "user.updated",
		UserID:    user.ID,
		Email:     user.Email,
		Data:      user,
	})

	return user, nil
}

func (s *UserService) AddAddress(userID int, req *models.CreateAddressRequest) (*models.Address, error) {
	address := &models.Address{
		UserID:      userID,
		Street:      req.Street,
		City:        req.City,
		State:       req.State,
		Country:     req.Country,
		PostalCode:  req.PostalCode,
		IsDefault:   req.IsDefault,
		AddressType: req.AddressType,
	}

	if address.Country == "" {
		address.Country = "Vietnam"
	}
	if address.AddressType == "" {
		address.AddressType = "shipping"
	}

	if err := s.addressRepo.Create(address); err != nil {
		return nil, err
	}

	return address, nil
}

func (s *UserService) GetAddresses(userID int) ([]models.Address, error) {
	return s.addressRepo.GetByUserID(userID)
}

func (s *UserService) UpdateAddress(userID int, addressID int, req *models.UpdateAddressRequest) (*models.Address, error) {
	address, err := s.addressRepo.GetByID(addressID)
	if err != nil {
		return nil, err
	}

	if address.UserID != userID {
		return nil, errors.New("unauthorized")
	}

	if req.Street != "" {
		address.Street = req.Street
	}
	if req.City != "" {
		address.City = req.City
	}
	if req.State != "" {
		address.State = req.State
	}
	if req.Country != "" {
		address.Country = req.Country
	}
	if req.PostalCode != "" {
		address.PostalCode = req.PostalCode
	}
	address.IsDefault = req.IsDefault
	if req.AddressType != "" {
		address.AddressType = req.AddressType
	}

	if err := s.addressRepo.Update(address); err != nil {
		return nil, err
	}

	return address, nil
}

func (s *UserService) DeleteAddress(userID int, addressID int) error {
	address, err := s.addressRepo.GetByID(addressID)
	if err != nil {
		return err
	}

	if address.UserID != userID {
		return errors.New("unauthorized")
	}

	return s.addressRepo.Delete(addressID, userID)
}

// Token generation helpers (simplified)
func generateToken(userID int, email, role, secret string, duration time.Duration) string {
	// In production, use proper JWT library
	return "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1c2VyX2lkIjoxLCJlbWFpbCI6ImFkbWluQGV4YW1wbGUuY29tIiwicm9sZSI6ImFkbWluIiwiZXhwIjoxNzA0MDY3MjAwfQ.mock-signature"
}

func validateToken(token, secret string) (*TokenClaims, error) {
	// In production, use proper JWT library
	return &TokenClaims{UserID: 1, Email: "test@example.com", Role: "customer"}, nil
}

type TokenClaims struct {
	UserID int
	Email  string
	Role   string
}
