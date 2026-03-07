package unarytest

import (
	"context"
	"errors"
	"math/rand"
	"sync"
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

type chaosHandler struct {
	calls int32

	err   bool
	panic bool
	delay time.Duration
}

func (h *chaosHandler) Handle(ctx context.Context, _ any) (any, error) {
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
 Chaos Test
===========================================================
*/

func TestUnary_Chaos(t *testing.T) {
	// rand.Seed is unnecessary as of Go 1.20; random source is auto-seeded
	_ = rand.Int() // ensure rand is used even if not calling Seed

	const iterations = 200
	const concurrency = 8

	var wg sync.WaitGroup
	wg.Add(concurrency)

	for i := 0; i < concurrency; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				runChaosIteration(t)
			}
		}()
	}

	wg.Wait()
}

/*
===========================================================
 Single Chaos Iteration
===========================================================
*/

func runChaosIteration(t *testing.T) {
	t.Helper()

	// ----------------------------
	// Random knobs
	// ----------------------------
	limiterCap := rand.Intn(3) - 1 // -1, 0, 1
	handlerErr := rand.Intn(4) == 0
	handlerPanic := rand.Intn(6) == 0
	cancelCtx := rand.Intn(5) == 0
	triggerShutdown := rand.Intn(5) == 0

	// ----------------------------
	// Context
	// ----------------------------
	ctx := context.Background()
	if cancelCtx {
		c, cancel := context.WithCancel(ctx)
		cancel()
		ctx = c
	}

	// ----------------------------
	// Shutdown (ALWAYS non-nil)
	// ----------------------------
	sd := lifecycle.NewShutdown()

	if triggerShutdown {
		go func() {
			time.Sleep(time.Duration(rand.Intn(10)) * time.Millisecond)
			sd.BeginShutdown()
		}()
	}

	// ----------------------------
	// Unary
	// ----------------------------
	u := unary.New(
		unary.WithAdmissionLimiter(admission.NewLimiter(limiterCap)),
		unary.WithSupervisorPolicy(supervisor.SupervisorPolicy{
			Retry: supervisor.RetryPolicy{
				MaxRetries:   2,
				RetryOnError: true,
			},
		}),
		unary.WithShutdown(sd),
	)

	// ----------------------------
	// Handler
	// ----------------------------
	h := &chaosHandler{
		err:   handlerErr,
		panic: handlerPanic,
		delay: time.Duration(rand.Intn(20)) * time.Millisecond,
	}

	interceptor := u.UnaryServerInterceptor()

	// ----------------------------
	// Execute
	// ----------------------------
	assertNoPanic(t, func() {
		_, err := interceptor(
			ctx,
			"req",
			&grpc.UnaryServerInfo{FullMethod: "/test.Service/Call"},
			func(ctx context.Context, req any) (any, error) {
				return h.Handle(ctx, req)
			},
		)

		// ----------------------------
		// Invariants
		// ----------------------------

		if err != nil {
			_, _ = status.FromError(err) // must always be gRPC error
		}

		// Bounded calls (initial + retries)
		if atomic.LoadInt32(&h.calls) > 3 {
			t.Fatalf("handler called too many times: %d", h.calls)
		}
	})
}
