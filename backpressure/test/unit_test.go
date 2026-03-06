package backpressuretest

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/backpressure"
)

/*
====================================================
 POLICIES — PURE DECISION LOGIC
====================================================
*/

func TestResolveDecision(t *testing.T) {
	tests := []struct {
		name   string
		policy backpressure.Policy
		state  backpressure.State
		expect backpressure.Decision
	}{
		{
			name:   "hard reject with capacity",
			policy: backpressure.PolicyHardReject,
			state:  backpressure.State{HasCapacity: true},
			expect: backpressure.DecisionAllow,
		},
		{
			name:   "hard reject without capacity",
			policy: backpressure.PolicyHardReject,
			state:  backpressure.State{HasCapacity: false},
			expect: backpressure.DecisionReject,
		},
		{
			name:   "queue policy uses queue when full",
			policy: backpressure.PolicyQueue,
			state:  backpressure.State{HasCapacity: false, QueueAvailable: true},
			expect: backpressure.DecisionQueue,
		},
		{
			name:   "queue policy rejects when full and no queue",
			policy: backpressure.PolicyQueue,
			state:  backpressure.State{HasCapacity: false, QueueAvailable: false},
			expect: backpressure.DecisionReject,
		},
		{
			name:   "soft allow ignores capacity",
			policy: backpressure.PolicySoftAllow,
			state:  backpressure.State{HasCapacity: false},
			expect: backpressure.DecisionAllow,
		},
		{
			name:   "soft allow with signal emits signal when full",
			policy: backpressure.PolicySoftAllowWithSignal,
			state:  backpressure.State{HasCapacity: false},
			expect: backpressure.DecisionAllowWithSignal,
		},
		{
			name:   "unknown policy fails closed",
			policy: backpressure.Policy(999),
			state:  backpressure.State{HasCapacity: true},
			expect: backpressure.DecisionReject,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := backpressure.ResolveDecision(tt.policy, tt.state); got != tt.expect {
				t.Fatalf("expected %v got %v", tt.expect, got)
			}
		})
	}
}

/*
====================================================
 LIMITER — ATOMIC CAPACITY
====================================================
*/

func TestLimiter_BasicAcquireRelease(t *testing.T) {
	l := backpressure.NewLimiter(2)

	if !l.TryAcquire() {
		t.Fatal("expected acquire")
	}
	if !l.TryAcquire() {
		t.Fatal("expected second acquire")
	}
	if l.TryAcquire() {
		t.Fatal("should not acquire beyond capacity")
	}

	l.Release()
	if !l.TryAcquire() {
		t.Fatal("expected acquire after release")
	}
}

func TestLimiter_ZeroCapacity(t *testing.T) {
	l := backpressure.NewLimiter(0)

	if l.TryAcquire() {
		t.Fatal("should never acquire with zero capacity")
	}
}

func TestLimiter_ConcurrentAcquire(t *testing.T) {
	const cap = 5
	const workers = 50

	l := backpressure.NewLimiter(cap)
	var max atomic.Int32
	var cur atomic.Int32

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if l.TryAcquire() {
				n := cur.Add(1)
				for {
					m := max.Load()
					if n <= m || max.CompareAndSwap(m, n) {
						break
					}
				}
				time.Sleep(5 * time.Millisecond)
				cur.Add(-1)
				l.Release()
			}
		}()
	}

	wg.Wait()

	if max.Load() > int32(cap) {
		t.Fatalf("capacity exceeded: %d > %d", max.Load(), cap)
	}
}

func TestLimiter_ReleaseWithoutAcquire(t *testing.T) {
	l := backpressure.NewLimiter(1)
	l.Release() // must not panic
}

/*
====================================================
 QUEUE — FIFO BLOCKING SEMANTICS
====================================================
*/

func TestQueue_WaitAndRelease(t *testing.T) {
	q := backpressure.NewQueue()

	ctx := context.Background()

	done := make(chan struct{})

	go func() {
		if err := q.Wait(ctx); err != nil {
			t.Errorf("unexpected error: %v", err)
		}
		close(done)
	}()

	// Ensure it is blocked (give scheduler time)
	select {
	case <-done:
		t.Fatal("waiter should be blocked")
	case <-time.After(20 * time.Millisecond):
		// correct: still blocked
	}

	q.Release()

	select {
	case <-done:
		// success
	case <-time.After(100 * time.Millisecond):
		t.Fatal("waiter not released")
	}
}

func TestQueue_ContextCancel(t *testing.T) {
	q := backpressure.NewQueue()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := q.Wait(ctx)
	if err == nil {
		t.Fatal("expected cancellation error")
	}
}

func TestQueue_CloseWakesAll(t *testing.T) {
	q := backpressure.NewQueue()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	const n = 5
	done := make(chan struct{}, n)

	for i := 0; i < n; i++ {
		go func() {
			_ = q.Wait(ctx)
			done <- struct{}{}
		}()
	}

	// Ensure all are blocked
	time.Sleep(20 * time.Millisecond)

	q.Close()

	for i := 0; i < n; i++ {
		select {
		case <-done:
		case <-ctx.Done():
			t.Fatal("waiter not released on close")
		}
	}
}

func TestQueue_CloseThenWait(t *testing.T) {
	q := backpressure.NewQueue()
	q.Close()

	if err := q.Wait(context.Background()); err != backpressure.ErrQueueClosed {
		t.Fatalf("expected ErrQueueClosed got %v", err)
	}
}
