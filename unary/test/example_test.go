package unarytest

import (
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/supervisor"
	"github.com/abhipray-cpu/grip/unary"
)

func ExampleUnary_basic() {
	u := unary.New(
		unary.WithAdmissionLimiter(admission.NewLimiter(10)),
	)

	interceptor := u.UnaryServerInterceptor()

	resp, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/example.Service/Call"},
		func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		},
	)

	fmt.Println(resp, err)

	// Output:
	// ok <nil>
}

func ExampleUnary_withAdmissionLimiter() {
	u := unary.New(
		unary.WithAdmissionLimiter(admission.NewLimiter(1)),
	)

	interceptor := u.UnaryServerInterceptor()

	_, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/example.Service/Call"},
		func(ctx context.Context, req any) (any, error) {
			return "ok", nil
		},
	)

	fmt.Println(status.Code(err))

	// Output:
	// OK
}

func ExampleUnary_withRetryPolicy() {
	u := unary.New(
		unary.WithAdmissionLimiter(admission.NewLimiter(1)),
		unary.WithSupervisorPolicy(supervisor.SupervisorPolicy{
			Retry: supervisor.RetryPolicy{
				MaxRetries:   2,
				RetryOnError: true,
			},
		}),
	)

	interceptor := u.UnaryServerInterceptor()

	attempts := 0

	_, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/example.Service/Call"},
		func(ctx context.Context, req any) (any, error) {
			attempts++
			return nil, errors.New("temporary failure")
		},
	)

	fmt.Println(status.Code(err), attempts)

	// Output:
	// Unknown 3
}

func ExampleUnary_withShutdown() {
	shutdown := lifecycle.NewShutdown()

	u := unary.New(
		unary.WithAdmissionLimiter(admission.NewLimiter(1)),
		unary.WithShutdown(shutdown),
	)

	interceptor := u.UnaryServerInterceptor()

	go func() {
		time.Sleep(10 * time.Millisecond)
		shutdown.BeginShutdown()
	}()

	_, err := interceptor(
		context.Background(),
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/example.Service/Call"},
		func(ctx context.Context, req any) (any, error) {
			time.Sleep(100 * time.Millisecond)
			return "ok", nil
		},
	)

	fmt.Println(status.Code(err))

	// Output:
	// Canceled
}
