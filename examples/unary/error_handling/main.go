package main

import (
	"context"
	"fmt"
	"time"

	"github.com/abhipray-cpu/grip/unary"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func main() {
	fmt.Println("=== GRIP Unary RPC - Error Handling ===")
	fmt.Println()

	// Demonstrate different error scenarios
	scenarios := []struct {
		name    string
		handler func(context.Context, any) (any, error)
	}{
		{
			name: "Handler Error (codes.Unknown)",
			handler: func(ctx context.Context, req any) (any, error) {
				return nil, fmt.Errorf("database connection failed")
			},
		},
		{
			name: "Handler Panic (codes.Unknown)",
			handler: func(ctx context.Context, req any) (any, error) {
				panic("unexpected panic!")
			},
		},
		{
			name: "Success",
			handler: func(ctx context.Context, req any) (any, error) {
				return "Success response", nil
			},
		},
	}

	for i, scenario := range scenarios {
		fmt.Printf("--- Scenario %d: %s ---\n", i+1, scenario.name)

		// Create unary instance with defaults
		u := unary.New()

		interceptor := u.UnaryServerInterceptor()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		resp, err := interceptor(
			ctx,
			"test",
			&grpc.UnaryServerInfo{FullMethod: "/example.Service/Test"},
			scenario.handler,
		)

		if err != nil {
			// Extract gRPC status code
			st, _ := status.FromError(err)

			fmt.Printf("  Error occurred\n")
			fmt.Printf("  gRPC Code: %s\n", st.Code())
			fmt.Printf("  Message: %s\n", st.Message())

			// Handle based on code
			switch st.Code() {
			case codes.Unknown:
				fmt.Println("  -> Handler error or panic (retried automatically)")
			case codes.ResourceExhausted:
				fmt.Println("  -> System overloaded (implement backoff)")
			case codes.Unavailable:
				fmt.Println("  -> Server unavailable (try different instance)")
			case codes.Canceled:
				fmt.Println("  -> Request cancelled (don't retry)")
			}
		} else {
			fmt.Printf("  Success: %v\n", resp)
		}
		fmt.Println()
	}

	fmt.Println("=== Example Complete ===")
}
