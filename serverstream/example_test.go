package serverstream

import (
	"context"
	"log"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"google.golang.org/grpc"
)

/*
===========================================================

	Example: Basic server-stream execution

===========================================================

This example shows the simplest usage of the server-stream
engine. A handler sends a few messages and exits normally.
*/
func ExampleEngine_basicStream() {
	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(10)),
	)

	engine := NewEngine(cfg)

	stream := NewStream(
		context.Background(),
		&fakeServerStream{},
	)

	handler := func(ctx context.Context, s *Stream) error {
		for i := 0; i < 3; i++ {
			if err := s.Send(i); err != nil {
				return err
			}
		}
		return nil
	}

	_ = engine.Run(
		context.Background(),
		stream,
		core.AdmissionSoftAllow,
		handler,
	)

	// Output:
}

/*
===========================================================

	Example: gRPC StreamServerInterceptor

===========================================================

Most users integrate Grip via the gRPC interceptor.
The engine handles admission, lifecycle, and safety.
*/
func ExampleStreamServerInterceptor() {
	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(100)),
	)

	engine := NewEngine(cfg)

	grpcServer := grpc.NewServer(
		grpc.StreamInterceptor(
			StreamServerInterceptor(engine, cfg),
		),
	)

	_ = grpcServer

	// Output:
}

/*
===========================================================

	Example: Admission modes

===========================================================

Admission mode is chosen per execution.
This allows different endpoints to use different semantics.
*/
func ExampleEngine_admissionModes() {
	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(0)),
	)

	engine := NewEngine(cfg)

	stream := NewStream(
		context.Background(),
		&fakeServerStream{},
	)

	handler := func(ctx context.Context, s *Stream) error {
		// Under soft-allow, handler may still execute
		// even if capacity is exhausted.
		return s.Send("hello")
	}

	_ = engine.Run(
		context.Background(),
		stream,
		core.AdmissionSoftAllow,
		handler,
	)

	// Output:
}

/*
===========================================================

	Example: Graceful shutdown

===========================================================

Once shutdown begins:
- New executions observe shutdown
- In-flight handlers receive cancellation
- Streams close safely
*/
func ExampleEngine_gracefulShutdown() {
	shutdown := lifecycle.NewShutdown()

	cfg := buildConfig(
		WithShutdown(shutdown),
	)

	engine := NewEngine(cfg)

	stream := NewStream(
		context.Background(),
		&fakeServerStream{},
	)

	handler := func(ctx context.Context, s *Stream) error {
		for {
			select {
			case <-ctx.Done():
				log.Println("stream canceled")
				return ctx.Err()
			default:
				_ = s.Send("tick")
				time.Sleep(10 * time.Millisecond)
			}
		}
	}

	go func() {
		time.Sleep(50 * time.Millisecond)
		shutdown.BeginShutdown()
	}()

	_ = engine.Run(
		context.Background(),
		stream,
		core.AdmissionSoftAllow,
		handler,
	)

	// Output:
}

/*
===========================================================

	Example: Panic safety

===========================================================

Panics inside handlers are always recovered.
They never escape the engine.
*/
func ExampleEngine_panicSafety() {
	cfg := buildConfig()

	engine := NewEngine(cfg)

	stream := NewStream(
		context.Background(),
		&fakeServerStream{},
	)

	handler := func(ctx context.Context, s *Stream) error {
		panic("unexpected bug")
	}

	_ = engine.Run(
		context.Background(),
		stream,
		core.AdmissionSoftAllow,
		handler,
	)

	// Output:
}
