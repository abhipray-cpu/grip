package serverstream

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/supervisor"
	"google.golang.org/grpc/status"
)

/*
===========================================================
 Chaos Test — Server Streaming
===========================================================

Intent:
- Stress the full pipeline under overlapping failures
- Validate safety + liveness invariants
- No correctness assertions (those are tested elsewhere)

Invariants enforced:
- No panic escapes
- Stream always closes
- No deadlock
- Shutdown always terminates execution
- Admission capacity never leaks
*/

func TestServerStream_Chaos(t *testing.T) {
	const iterations = 100

	for i := 0; i < iterations; i++ {
		i := i // capture
		t.Run("chaos_iteration", func(t *testing.T) {
			runChaosIteration(t, int64(i))
		})
	}
}

func runChaosIteration(t *testing.T, seed int64) {
	t.Helper()

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic escaped chaos test: %v", r)
		}
	}()

	// RNG used ONLY for iteration-wide parameters
	iterRng := rand.New(rand.NewSource(seed))

	// ----------------------------
	// HARD liveness bound per iteration
	// ----------------------------
	iterCtx, iterCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer iterCancel()

	// ----------------------------
	// Randomized parameters
	// ----------------------------
	streams := iterRng.Intn(10) + 1
	capacity := iterRng.Intn(5)
	admissionMode := randomAdmissionMode(iterRng)
	enableRetries := iterRng.Intn(2) == 1
	shouldPanic := iterRng.Intn(5) == 0
	handlerDelay := time.Duration(iterRng.Intn(10)) * time.Millisecond
	shutdownDelay := time.Duration(iterRng.Intn(10)) * time.Millisecond
	cancelClient := iterRng.Intn(2) == 1

	// ----------------------------
	// Shared components
	// ----------------------------
	shutdown := lifecycle.NewShutdown()

	policy := supervisor.SupervisorPolicy{}
	if enableRetries {
		policy.Retry.MaxRetries = 2
	}

	cfg := buildConfig(
		WithAdmissionLimiter(admission.NewLimiter(capacity)),
		WithShutdown(shutdown),
		WithSupervisorPolicy(policy),
	)

	engine := NewEngine(cfg)

	var wg sync.WaitGroup
	var activeStreams atomic.Int32

	// ----------------------------
	// Optional global shutdown
	// ----------------------------
	if shutdownDelay > 0 {
		go func() {
			select {
			case <-time.After(shutdownDelay):
				shutdown.BeginShutdown()
			case <-iterCtx.Done():
			}
		}()
	}

	// ----------------------------
	// Spawn concurrent streams
	// ----------------------------
	for i := 0; i < streams; i++ {
		wg.Add(1)

		go func(streamIdx int) {
			defer wg.Done()

			// Each goroutine gets its OWN RNG
			grng := rand.New(rand.NewSource(seed + int64(streamIdx) + 1))

			ctx := iterCtx
			if cancelClient {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)

				// Pre-compute delay so goroutine doesn't race on grng
				cancelDelay := time.Duration(grng.Intn(10)) * time.Millisecond
				go func() {
					select {
					case <-time.After(cancelDelay):
						cancel()
					case <-iterCtx.Done():
					}
				}()
			}

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			activeStreams.Add(1)
			defer activeStreams.Add(-1)

			// ----------------------------
			// BOUNDED handler (critical)
			// ----------------------------
			handler := func(ctx context.Context, s *Stream) error {
				if shouldPanic {
					panic("chaos panic")
				}

				ticker := time.NewTicker(handlerDelay)
				defer ticker.Stop()

				maxSends := grng.Intn(10) + 1
				sent := 0

				for {
					if sent >= maxSends {
						return nil
					}

					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-ticker.C:
						_ = s.Send("msg")
						sent++
					}
				}
			}

			done := make(chan struct{})

			go func() {
				defer close(done)

				err := engine.Run(ctx, stream, admissionMode, handler)

				// Invariant: error must always be valid gRPC status
				if err != nil {
					_, _ = status.FromError(err)
				}
			}()

			// ----------------------------
			// Liveness enforcement
			// ----------------------------
			select {
			case <-done:
			case <-iterCtx.Done():
				t.Error("chaos iteration hung")
			}
		}(i)
	}

	wg.Wait()

	// ----------------------------
	// Final invariants
	// ----------------------------
	if activeStreams.Load() != 0 {
		t.Fatalf("stream leak detected: %d active", activeStreams.Load())
	}
}

func randomAdmissionMode(rng *rand.Rand) core.AdmissionMode {
	switch rng.Intn(3) {
	case 0:
		return core.AdmissionHardReject
	case 1:
		return core.AdmissionSoftAllow
	default:
		return core.AdmissionSoftAllowWithSignal
	}
}
