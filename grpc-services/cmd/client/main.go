package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ecommerce/grpc-services/pkg/ecommerce"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/emptypb"
)

func main() {
	fmt.Println("=== gRPC Client Examples ===")

	// Connect to gRPC server
	conn, err := grpc.Dial("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer conn.Close()

	client := ecommerce.NewUserServiceClient(conn)

	// Example 1: Simple RPC - Create User
	fmt.Println("\n--- Example 1: Create User ---")
	createUser(client)

	// Example 2: Simple RPC - Get User
	fmt.Println("\n--- Example 2: Get User ---")
	getUser(client)

	// Example 3: Simple RPC - List Users
	fmt.Println("\n--- Example 3: List Users ---")
	listUsers(client)

	// Example 4: Server Streaming - Stream User Updates
	fmt.Println("\n--- Example 4: Server Streaming ---")
	streamUserUpdates(client)

	// Example 5: Client Streaming - Create Users Stream
	fmt.Println("\n--- Example 5: Client Streaming ---")
	createUsersStream(client)

	// Example 6: Bidirectional Streaming
	fmt.Println("\n--- Example 6: Bidirectional Streaming ---")
	manageUsersStream(client)
}

func createUser(client ecommerce.UserServiceClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.CreateUser(ctx, &ecommerce.CreateUserRequest{
		Email:  "john@example.com",
		Password: "password123",
		Name:   "John Doe",
		Phone:  "+1234567890",
		Role:   "customer",
	})

	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	fmt.Printf("Created user: ID=%d, Email=%s, Name=%s\n", resp.Id, resp.Email, resp.Name)
}

func getUser(client ecommerce.UserServiceClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.GetUser(ctx, &ecommerce.GetUserRequest{Id: 1})
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	fmt.Printf("User: ID=%d, Email=%s, Name=%s\n", resp.Id, resp.Email, resp.Name)
}

func listUsers(client ecommerce.UserServiceClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	resp, err := client.ListUsers(ctx, &ecommerce.ListUsersRequest{
		Page: 1,
		Limit: 10,
	})

	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	fmt.Printf("Total users: %d\n", resp.Total)
	for _, user := range resp.Users {
		fmt.Printf("  - ID=%d, Email=%s\n", user.Id, user.Email)
	}
}

func streamUserUpdates(client ecommerce.UserServiceClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.StreamUserUpdates(ctx, &emptypb.Empty{})
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	fmt.Println("Receiving user updates...")

	for {
		event, err := stream.Recv()
		if err != nil {
			break
		}
		fmt.Printf("Received update: Type=%s, User=%s\n", event.EventType, event.User.Name)
	}
}

func createUsersStream(client ecommerce.UserServiceClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.CreateUsersStream(ctx)
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	// Send multiple users
	users := []struct {
		Email    string
		Name     string
		Password string
	}{
		{"user1@example.com", "User One", "pass1"},
		{"user2@example.com", "User Two", "pass2"},
		{"user3@example.com", "User Three", "pass3"},
	}

	for _, u := range users {
		err := stream.Send(&ecommerce.CreateUserRequest{
			Email:    u.Email,
			Name:     u.Name,
			Password: u.Password,
		})
		if err != nil {
			log.Printf("Send error: %v", err)
		}
	}

	resp, err := stream.CloseAndRecv()
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	fmt.Printf("Created %d users\n", resp.CreatedCount)
}

func manageUsersStream(client ecommerce.UserServiceClient) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	stream, err := client.ManageUsersStream(ctx)
	if err != nil {
		log.Printf("Error: %v", err)
		return
	}

	// Channel for receiving responses
	done := make(chan struct{})

	// Receive messages in goroutine
	go func() {
		for {
			resp, err := stream.Recv()
			if err != nil {
				close(done)
				return
			}

			switch r := resp.Response.(type) {
			case *ecommerce.UserStreamResponse_User:
				fmt.Printf("Response user: %s\n", r.User.Name)
			case *ecommerce.UserStreamResponse_Message:
				fmt.Printf("Response message: %s\n", r.Message)
			}
		}
	}()

	// Send create request
	err = stream.Send(&ecommerce.UserStreamRequest{
		Request: &ecommerce.UserStreamRequest_Create{
			Create: &ecommerce.CreateUserRequest{
				Email:    "stream@example.com",
				Name:     "Stream User",
				Password: "pass",
			},
		},
	})
	if err != nil {
		log.Printf("Send error: %v", err)
	}

	// Send update request
	err = stream.Send(&ecommerce.UserStreamRequest{
		Request: &ecommerce.UserStreamRequest_Update{
			Update: &ecommerce.UpdateUserRequest{
				Id:   1,
				Name: "Updated Name",
			},
		},
	})
	if err != nil {
		log.Printf("Send error: %v", err)
	}

	<-done
}
