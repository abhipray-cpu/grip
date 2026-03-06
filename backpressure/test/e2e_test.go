package backpressuretest

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/backpressure"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
)

/*
-------------------------------------------------
 Helpers
-------------------------------------------------
*/

func mustComplete(t *testing.T, d time.Duration, fn func()) {
	t.Helper()

	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(d):
		t.Fatal("test timed out")
	}
}

func ctxWithTimeout(d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	// cancel is intentionally not deferred here as the caller is responsible for cleanup
	_ = cancel
	return ctx
}

/*
-------------------------------------------------
 A. Admission semantics (policy correctness)
-------------------------------------------------
*/

// HARD REJECT:
// - only concurrent capacity is limited
// - executions after release are allowed
func TestController_HardReject(t *testing.T) {
	ctrl := backpressure.NewController(
		backpressure.PolicyHardReject,
		backpressure.NewQueue(),
		backpressure.NewLimiter(1),
	)

	var inUse atomic.Int32
	var max atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			acquired, err := ctrl.Acquire(context.Background())
			if err != nil {
				if !errors.Is(err, ierrors.ErrAdmissionRejected) {
					t.Errorf("unexpected error: %v", err)
				}
				return
			}

			if acquired {
				n := inUse.Add(1)
				for {
					m := max.Load()
					if n <= m || max.CompareAndSwap(m, n) {
						break
					}
				}

				time.Sleep(2 * time.Millisecond)
				inUse.Add(-1)
				ctrl.Release(true)
			}
		}()
	}

	mustComplete(t, 500*time.Millisecond, wg.Wait)

	if max.Load() > 1 {
		t.Fatalf("capacity exceeded: %d > 1", max.Load())
	}
}

// SOFT ALLOW:
// - execution always allowed
// - capacity only applies when available
func TestController_SoftAllow(t *testing.T) {
	ctrl := backpressure.NewController(
		backpressure.PolicySoftAllow,
		backpressure.NewQueue(),
		backpressure.NewLimiter(1),
	)

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			acquired, err := ctrl.Acquire(context.Background())
			if err != nil {
				t.Errorf("unexpected error: %v", err)
				return
			}

			if acquired {
				time.Sleep(1 * time.Millisecond)
				ctrl.Release(true)
			}
		}()
	}

	mustComplete(t, 500*time.Millisecond, wg.Wait)
}

// SOFT ALLOW WITH SIGNAL:
// - allowed even when full
// - signal emitted when degraded
func TestController_SoftAllowWithSignal(t *testing.T) {
	ctrl := backpressure.NewController(
		backpressure.PolicySoftAllowWithSignal,
		backpressure.NewQueue(),
		backpressure.NewLimiter(1),
	)

	acquired, err := ctrl.Acquire(context.Background())
	if !acquired || err != nil {
		t.Fatal("first acquire must succeed without error")
	}

	_, err = ctrl.Acquire(context.Background())
	if !errors.Is(err, ierrors.ErrAdmissionSignaled) {
		t.Fatalf("expected admission signal, got %v", err)
	}

	ctrl.Release(true)
}

/*
-------------------------------------------------
 B. Queue semantics (blocking + FIFO)
-------------------------------------------------
*/

// FIFO is guaranteed ONLY among queued waiters
func TestController_Queue_FIFO(t *testing.T) {
	ctrl := backpressure.NewController(
		backpressure.PolicyQueue,
		backpressure.NewQueue(),
		backpressure.NewLimiter(1),
	)

	// Consume capacity so next callers MUST queue
	acquired, _ := ctrl.Acquire(context.Background())
	if !acquired {
		t.Fatal("initial acquire failed")
	}

	order := make(chan int, 2)

	// Force enqueue order deterministically
	go func() {
		time.Sleep(5 * time.Millisecond)
		acq, _ := ctrl.Acquire(ctxWithTimeout(500 * time.Millisecond))
		if acq {
			order <- 1
			ctrl.Release(true)
		}
	}()

	go func() {
		acq, _ := ctrl.Acquire(ctxWithTimeout(500 * time.Millisecond))
		if acq {
			order <- 2
			ctrl.Release(true)
		}
	}()

	time.Sleep(20 * time.Millisecond)
	ctrl.Release(true)

	first := <-order
	second := <-order

	if first != 2 || second != 1 {
		t.Fatalf("FIFO violated: got %d then %d", first, second)
	}
}

func TestController_Queue_Cancellation(t *testing.T) {
	ctrl := backpressure.NewController(
		backpressure.PolicyQueue,
		backpressure.NewQueue(),
		backpressure.NewLimiter(1),
	)

	acquired, _ := ctrl.Acquire(context.Background())
	if !acquired {
		t.Fatal("initial acquire failed")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	acquired, err := ctrl.Acquire(ctx)
	if acquired || err == nil {
		t.Fatal("expected cancellation to abort queued acquire")
	}

	ctrl.Release(true)
}

/*
-------------------------------------------------
 C. Close semantics
-------------------------------------------------
*/

func TestController_Close_WakesAll(t *testing.T) {
	queue := backpressure.NewQueue()
	ctrl := backpressure.NewController(
		backpressure.PolicyQueue,
		queue,
		backpressure.NewLimiter(1),
	)

	acquired, _ := ctrl.Acquire(context.Background())
	if !acquired {
		t.Fatal("initial acquire failed")
	}

	const waiters = 10
	var wg sync.WaitGroup
	wg.Add(waiters)

	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			_, _ = ctrl.Acquire(ctxWithTimeout(500 * time.Millisecond))
		}()
	}

	time.Sleep(20 * time.Millisecond)
	ctrl.Close()
	ctrl.Release(true)

	mustComplete(t, 500*time.Millisecond, wg.Wait)
}

/*
-------------------------------------------------
 D. Capacity safety (never exceed limit)
-------------------------------------------------
*/

func TestController_CapacityNeverExceeded(t *testing.T) {
	const capacity = 5
	const workers = 1000

	limiter := backpressure.NewLimiter(capacity)
	ctrl := backpressure.NewController(
		backpressure.PolicyQueue,
		backpressure.NewQueue(),
		limiter,
	)

	var inUse atomic.Int32
	var max atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			acquired, err := ctrl.Acquire(ctxWithTimeout(1 * time.Second))
			if err != nil || !acquired {
				return
			}

			n := inUse.Add(1)
			for {
				m := max.Load()
				if n <= m || max.CompareAndSwap(m, n) {
					break
				}
			}

			time.Sleep(2 * time.Millisecond)

			inUse.Add(-1)
			ctrl.Release(true)
		}()
	}

	mustComplete(t, 2*time.Second, wg.Wait)

	if max.Load() > int32(capacity) {
		t.Fatalf("capacity exceeded: %d > %d", max.Load(), capacity)
	}
}
