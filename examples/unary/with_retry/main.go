package main

import (
	"context"
	"fmt"
	"time"

	"github.com/abhipray-cpu/grip/supervisor"
	"github.com/abhipray-cpu/grip/unary"
	"google.golang.org/grpc"
)

func main() {
	fmt.Println("=== GRIP Unary RPC - With Retry Policy ===")
	fmt.Println()

	attemptCount := 0

	// Create unary instance with retry policy and admission limit
	u := unary.New(
		unary.WithAdmissionLimit(50), // max 50 concurrent RPCs
		unary.WithSupervisorPolicy(supervisor.SupervisorPolicy{
			Retry: supervisor.RetryPolicy{
				MaxRetries:   3,    // Try up to 3 times
				RetryOnError: true, // Retry on errors
			},
		}),
	)

	interceptor := u.UnaryServerInterceptor()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Handler that fails first 2 times, then succeeds
	handler := func(ctx context.Context, req any) (any, error) {
		attemptCount++
		fmt.Printf("Attempt #%d...\n", attemptCount)

		if attemptCount < 3 {
			// Simulate transient failure
			return nil, fmt.Errorf("transient error: database connection failed")
		}

		// Success on 3rd attempt
		name := req.(string)
		return fmt.Sprintf("Hello, %s! (succeeded after %d attempts)", name, attemptCount), nil
	}

	// Execute with retry
	fmt.Println("Executing unary RPC with retry policy...")
	fmt.Println()

	resp, err := interceptor(
		ctx,
		"World",
		&grpc.UnaryServerInfo{FullMethod: "/example.Service/Greet"},
		handler,
	)

	if err != nil {
		fmt.Printf("Error after retries: %v\n", err)
		return
	}

	// Display result
	fmt.Println()
	fmt.Printf("Success: %v\n", resp)
	fmt.Printf("Total attempts: %d\n", attemptCount)
	fmt.Println()
	fmt.Println("=== Example Complete ===")
}
