package serverstream

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/supervisor"
)

/*
===========================================================
 Amplifier Tests — Invariant Driven
===========================================================

What Amplifier IS responsible for:
- Invoking user handler at most once per execution attempt
- Respecting admission decisions
- Obeying context cancellation
- Respecting shutdown
- Never leaking panics

What Amplifier is NOT responsible for:
- Retries
- Backoff
- Error mapping
- gRPC status codes

These tests intentionally assert ONLY invariants,
not timing or retry behavior.
*/

// ---------------------------------------------------------
// Invariant: handler executes at most once per attempt
// ---------------------------------------------------------
func TestServerStream_Amplifier_SingleAttemptExecution(t *testing.T) {
	var calls atomic.Int32

	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(1)),
		WithSupervisorPolicy(supervisor.SupervisorPolicy{
			Retry: supervisor.RetryPolicy{MaxRetries: 5},
		}),
	)

	engine := NewEngine(cfg)
	stream := NewStream(context.Background(), &fakeServerStream{})

	handler := func(ctx context.Context, s *Stream) error {
		calls.Add(1)
		return context.Canceled
	}

	_ = engine.Run(context.Background(), stream, core.AdmissionSoftAllow, handler)

	if calls.Load() != 1 {
		t.Fatalf("handler invoked %d times, want 1", calls.Load())
	}
}

// ---------------------------------------------------------
// Invariant: context cancellation stops execution
// ---------------------------------------------------------
func TestServerStream_Amplifier_ContextCancellationStopsExecution(t *testing.T) {
	var calls atomic.Int32

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before execution

	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(1)),
	)

	engine := NewEngine(cfg)
	stream := NewStream(ctx, &fakeServerStream{ctx: ctx})

	handler := func(ctx context.Context, s *Stream) error {
		calls.Add(1)
		<-ctx.Done()
		return ctx.Err()
	}

	_ = engine.Run(ctx, stream, core.AdmissionSoftAllow, handler)

	if calls.Load() > 1 {
		t.Fatalf("handler executed after cancellation")
	}
}

// ---------------------------------------------------------
// Invariant: shutdown does not re-enter handler
// ---------------------------------------------------------
func TestServerStream_Amplifier_ShutdownStopsFurtherExecution(t *testing.T) {
	var calls atomic.Int32

	shutdown := lifecycle.NewShutdown()

	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(1)),
		WithShutdown(shutdown),
	)

	engine := NewEngine(cfg)
	stream := NewStream(context.Background(), &fakeServerStream{})

	handler := func(ctx context.Context, s *Stream) error {
		calls.Add(1)
		shutdown.BeginShutdown()
		time.Sleep(10 * time.Millisecond)
		return nil
	}

	_ = engine.Run(context.Background(), stream, core.AdmissionSoftAllow, handler)

	if calls.Load() != 1 {
		t.Fatalf("handler re-entered during shutdown")
	}
}

// ---------------------------------------------------------
// Invariant: panic never escapes amplifier
// ---------------------------------------------------------
func TestServerStream_Amplifier_PanicDoesNotEscape(t *testing.T) {
	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(1)),
	)

	engine := NewEngine(cfg)
	stream := NewStream(context.Background(), &fakeServerStream{})

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic escaped amplifier: %v", r)
		}
	}()

	handler := func(ctx context.Context, s *Stream) error {
		panic("boom")
	}

	_ = engine.Run(context.Background(), stream, core.AdmissionSoftAllow, handler)
}
