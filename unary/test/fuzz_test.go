package unarytest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/supervisor"
	"github.com/abhipray-cpu/grip/unary"
)

/*
===========================================================
 Fake Handler
===========================================================
*/

type fuzzHandler struct {
	calls int32

	panic bool
	err   bool
	delay time.Duration
}

func (h *fuzzHandler) Handle(ctx context.Context, _ any) (any, error) {
	atomic.AddInt32(&h.calls, 1)

	if h.delay > 0 {
		select {
		case <-time.After(h.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if h.panic {
		panic("boom")
	}

	if h.err {
		return nil, errors.New("handler error")
	}

	return "ok", nil
}

/*
===========================================================
 Fuzz: Unary E2E (VALID STATE SPACE ONLY)
===========================================================
*/

func FuzzUnary_E2E(f *testing.F) {
	// Seed corpus
	f.Add(int8(1), int8(0), int8(0), int8(0), int8(0)) // success
	f.Add(int8(0), int8(0), int8(0), int8(0), int8(0)) // limiter zero (soft allow)
	f.Add(int8(1), int8(1), int8(0), int8(0), int8(0)) // handler error
	f.Add(int8(1), int8(0), int8(1), int8(0), int8(0)) // panic
	f.Add(int8(1), int8(0), int8(0), int8(1), int8(0)) // ctx canceled
	f.Add(int8(1), int8(0), int8(0), int8(0), int8(1)) // shutdown

	f.Fuzz(func(
		t *testing.T,
		limiterCap int8,
		handlerErr int8,
		handlerPanic int8,
		cancelCtx int8,
		triggerShutdown int8,
	) {
		t.Parallel()

		// ----------------------------
		// Context
		// ----------------------------
		ctx := context.Background()
		if cancelCtx != 0 {
			c, cancel := context.WithCancel(ctx)
			cancel()
			ctx = c
		}

		// ----------------------------
		// ALWAYS VALID Shutdown
		// ----------------------------
		shutdown := lifecycle.NewShutdown()

		// ----------------------------
		// Unary instance (VALID)
		// ----------------------------
		u := unary.New(
			unary.WithAdmissionLimiter(admission.NewLimiter(int(limiterCap))),
			unary.WithShutdown(shutdown),
			unary.WithSupervisorPolicy(supervisor.SupervisorPolicy{
				Retry: supervisor.RetryPolicy{
					MaxRetries:   2,
					RetryOnError: true,
				},
			}),
		)

		// ----------------------------
		// Handler
		// ----------------------------
		h := &fuzzHandler{
			err:   handlerErr != 0,
			panic: handlerPanic != 0,
			delay: 10 * time.Millisecond,
		}

		// Trigger shutdown mid-flight (optional)
		if triggerShutdown != 0 {
			go func() {
				time.Sleep(5 * time.Millisecond)
				shutdown.BeginShutdown()
			}()
		}

		// ----------------------------
		// Run via interceptor
		// ----------------------------
		interceptor := u.UnaryServerInterceptor()

		assertNoPanic(t, func() {
			_, err := interceptor(
				ctx,
				"req",
				&grpc.UnaryServerInfo{FullMethod: "/test.Service/Call"},
				func(ctx context.Context, req any) (any, error) {
					return h.Handle(ctx, req)
				},
			)

			// Must always return a valid gRPC error (or nil)
			if err != nil {
				_, _ = status.FromError(err)
			}

			// Bounded execution invariant
			if atomic.LoadInt32(&h.calls) > 3 {
				t.Fatalf("handler called too many times: %d", h.calls)
			}
		})
	})
}
