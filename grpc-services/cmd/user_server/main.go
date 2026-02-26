package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"

	"github.com/ecommerce/grpc-services/pkg/ecommerce"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// UserServiceServer implements the UserService gRPC service
type UserServiceServer struct {
	ecommerce.UnimplementedUserServiceServer
	users map[int64]*ecommerce.User
	mu    sync.RWMutex
	nextID int64
}

// NewUserServiceServer creates a new user service server
func NewUserServiceServer() *UserServiceServer {
	return &UserServiceServer{
		users:  make(map[int64]*ecommerce.User),
		nextID: 1,
	}
}

func (s *UserServiceServer) CreateUser(ctx context.Context, req *ecommerce.CreateUserRequest) (*ecommerce.User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	user := &ecommerce.User{
		Id:        s.nextID,
		Email:     req.Email,
		Name:      req.Name,
		Phone:     req.Phone,
		Role:      req.Role,
		IsActive:  true,
		CreatedAt: timestamppb.Now(),
		UpdatedAt: timestamppb.Now(),
	}

	s.users[s.nextID] = user
	s.nextID++

	log.Printf("[gRPC] Created user: %d - %s", user.Id, user.Email)
	return user, nil
}

func (s *UserServiceServer) GetUser(ctx context.Context, req *ecommerce.GetUserRequest) (*ecommerce.User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	user, ok := s.users[req.Id]
	if !ok {
		return nil, fmt.Errorf("user not found: %d", req.Id)
	}

	return user, nil
}

func (s *UserServiceServer) GetUserByEmail(ctx context.Context, req *ecommerce.GetUserByEmailRequest) (*ecommerce.User, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	for _, user := range s.users {
		if user.Email == req.Email {
			return user, nil
		}
	}

	return nil, fmt.Errorf("user not found: %s", req.Email)
}

func (s *UserServiceServer) UpdateUser(ctx context.Context, req *ecommerce.UpdateUserRequest) (*ecommerce.User, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	user, ok := s.users[req.Id]
	if !ok {
		return nil, fmt.Errorf("user not found: %d", req.Id)
	}

	if req.Name != "" {
		user.Name = req.Name
	}
	if req.Phone != "" {
		user.Phone = req.Phone
	}
	user.UpdatedAt = timestamppb.Now()

	log.Printf("[gRPC] Updated user: %d", user.Id)
	return user, nil
}

func (s *UserServiceServer) DeleteUser(ctx context.Context, req *ecommerce.DeleteUserRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.users[req.Id]; !ok {
		return nil, fmt.Errorf("user not found: %d", req.Id)
	}

	delete(s.users, req.Id)
	log.Printf("[gRPC] Deleted user: %d", req.Id)

	return &emptypb.Empty{}, nil
}

func (s *UserServiceServer) ListUsers(ctx context.Context, req *ecommerce.ListUsersRequest) (*ecommerce.ListUsersResponse, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var users []*ecommerce.User
	for _, user := range s.users {
		users = append(users, user)
	}

	return &ecommerce.ListUsersResponse{
		Users: users,
		Total: int32(len(users)),
		Page:  req.Page,
		Limit: req.Limit,
	}, nil
}

func (s *UserServiceServer) Login(ctx context.Context, req *ecommerce.LoginRequest) (*ecommerce.LoginResponse, error) {
	// Find user by email
	user, err := s.GetUserByEmail(ctx, &ecommerce.GetUserByEmailRequest{Email: req.Email})
	if err != nil {
		return nil, fmt.Errorf("invalid credentials")
	}

	// In production, validate password here
	// For demo, just return tokens

	return &ecommerce.LoginResponse{
		AccessToken:  "access_token_" + user.Email,
		RefreshToken: "refresh_token_" + user.Email,
		User:         user,
	}, nil
}

func (s *UserServiceServer) ValidateToken(ctx context.Context, req *ecommerce.ValidateTokenRequest) (*ecommerce.ValidateTokenResponse, error) {
	// Demo implementation - always valid
	return &ecommerce.ValidateTokenResponse{
		Valid:  true,
		UserId: 1,
		Email:  "user@example.com",
		Role:   "customer",
	}, nil
}

// Server streaming example - sends user updates
func (s *UserServiceServer) StreamUserUpdates(req *emptypb.Empty, stream ecommerce.UserService_StreamUserUpdatesServer) error {
	log.Println("[gRPC] Client subscribed to user updates stream")

	// Simulate sending updates every few seconds
	for i := 0; i < 10; i++ {
		user := &ecommerce.User{
			Id:        int64(i + 1),
			Email:     fmt.Sprintf("user%d@example.com", i+1),
			Name:      fmt.Sprintf("User %d", i+1),
			Role:      "customer",
			IsActive:  true,
			CreatedAt: timestamppb.Now(),
		}

		event := &ecommerce.UserEvent{
			EventType: "user.created",
			User:      user,
			Timestamp: timestamppb.Now(),
		}

		if err := stream.Send(event); err != nil {
			return err
		}

		log.Printf("[gRPC] Sent user update: %d", user.Id)
	}

	return nil
}

// Client streaming example - receives multiple users to create
func (s *UserServiceServer) CreateUsersStream(stream ecommerce.UserService_CreateUsersStreamServer) error {
	log.Println("[gRPC] Receiving users stream...")

	var createdCount int32
	for {
		req, err := stream.Recv()
		if err != nil {
			break
		}

		user, err := s.CreateUser(stream.Context(), req)
		if err != nil {
			log.Printf("[gRPC] Failed to create user: %v", err)
			continue
		}

		createdCount++
		log.Printf("[gRPC] Created user from stream: %d - %s", user.Id, user.Email)
	}

	return stream.SendAndClose(&ecommerce.CreateUsersStreamResponse{
		CreatedCount: createdCount,
	})
}

// Bidirectional streaming example
func (s *UserServiceServer) ManageUsersStream(stream ecommerce.UserService_ManageUsersStreamServer) error {
	log.Println("[gRPC] Bidirectional stream started")

	for {
		req, err := stream.Recv()
		if err != nil {
			return err
		}

		var resp *ecommerce.UserStreamResponse

		switch r := req.Request.(type) {
		case *ecommerce.UserStreamRequest_Create:
			user, err := s.CreateUser(stream.Context(), r.Create)
			if err != nil {
				resp = &ecommerce.UserStreamResponse{
					Response: &ecommerce.UserStreamResponse_Message{
						Message: fmt.Sprintf("Error: %v", err),
					},
				}
			} else {
				resp = &ecommerce.UserStreamResponse{
					Response: &ecommerce.UserStreamResponse_User{
						User: user,
					},
				}
			}

		case *ecommerce.UserStreamRequest_Update:
			user, err := s.UpdateUser(stream.Context(), r.Update)
			if err != nil {
				resp = &ecommerce.UserStreamResponse{
					Response: &ecommerce.UserStreamResponse_Message{
						Message: fmt.Sprintf("Error: %v", err),
					},
				}
			} else {
				resp = &ecommerce.UserStreamResponse{
					Response: &ecommerce.UserStreamResponse_User{
						User: user,
					},
				}
			}

		case *ecommerce.UserStreamRequest_Delete:
			err := s.DeleteUser(stream.Context(), r.Delete)
			if err != nil {
				resp = &ecommerce.UserStreamResponse{
					Response: &ecommerce.UserStreamResponse_Message{
						Message: fmt.Sprintf("Error: %v", err),
					},
				}
			} else {
				resp = &ecommerce.UserStreamResponse{
					Response: &ecommerce.UserStreamResponse_Message{
						Message: "User deleted successfully",
					},
				}
			}
		}

		if err := stream.Send(resp); err != nil {
			return err
		}
	}
}

func main() {
	// Create listener
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Failed to listen: %v", err)
	}

	// Create gRPC server
	grpcServer := grpc.NewServer()

	// Register services
	ecommerce.RegisterUserServiceServer(grpcServer, NewUserServiceServer())

	log.Println("gRPC User Service starting on :50051")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("Failed to serve: %v", err)
	}
}
