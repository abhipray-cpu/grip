package circuitbreaker_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/internal/circuitbreaker"
)

// ============================
// State String Tests
// ============================

func TestState_String(t *testing.T) {
	tests := []struct {
		state circuitbreaker.State
		want  string
	}{
		{circuitbreaker.StateClosed, "closed"},
		{circuitbreaker.StateOpen, "open"},
		{circuitbreaker.StateHalfOpen, "half-open"},
		{circuitbreaker.State(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.state.String(); got != tt.want {
			t.Errorf("State(%d).String() = %q, want %q", tt.state, got, tt.want)
		}
	}
}

// ============================
// Basic Lifecycle Tests
// ============================

func TestBreaker_InitialState(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.DefaultConfig())
	if cb.State() != circuitbreaker.StateClosed {
		t.Fatalf("expected closed, got %s", cb.State())
	}
}

func TestBreaker_AllowWhenClosed(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.DefaultConfig())
	if err := cb.Allow(); err != nil {
		t.Fatalf("closed circuit should allow: %v", err)
	}
}

func TestBreaker_TripsOpen(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 3,
		Timeout:          time.Hour, // won't transition during test
	})

	// 3 failures should trip the circuit
	for i := 0; i < 3; i++ {
		if err := cb.Allow(); err != nil {
			t.Fatalf("request %d should be allowed: %v", i, err)
		}
		cb.RecordFailure()
	}

	if cb.State() != circuitbreaker.StateOpen {
		t.Fatalf("expected open after %d failures, got %s", 3, cb.State())
	}

	// Next request should be rejected
	if err := cb.Allow(); err == nil {
		t.Fatal("open circuit should reject")
	} else if !circuitbreaker.IsCircuitOpen(err) {
		t.Fatalf("expected ErrCircuitOpen, got %v", err)
	}
}

func TestBreaker_SuccessResets(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 3,
		Timeout:          time.Hour,
	})

	// 2 failures, then success
	_ = cb.Allow()
	cb.RecordFailure()
	_ = cb.Allow()
	cb.RecordFailure()
	_ = cb.Allow()
	cb.RecordSuccess() // resets failure count

	// 2 more failures — should NOT trip (reset happened)
	_ = cb.Allow()
	cb.RecordFailure()
	_ = cb.Allow()
	cb.RecordFailure()

	if cb.State() != circuitbreaker.StateClosed {
		t.Fatalf("expected closed (success should reset failures), got %s", cb.State())
	}
}

func TestBreaker_OpenToHalfOpen(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 1,
		Timeout:          50 * time.Millisecond,
	})

	_ = cb.Allow()
	cb.RecordFailure()

	if cb.State() != circuitbreaker.StateOpen {
		t.Fatal("expected open")
	}

	// Wait for timeout
	time.Sleep(80 * time.Millisecond)

	// Next Allow should transition to half-open and succeed
	if err := cb.Allow(); err != nil {
		t.Fatalf("should transition to half-open: %v", err)
	}

	if cb.State() != circuitbreaker.StateHalfOpen {
		t.Fatalf("expected half-open, got %s", cb.State())
	}
}

func TestBreaker_HalfOpenToClosedOnSuccess(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold:    1,
		SuccessThreshold:    2,
		Timeout:             10 * time.Millisecond,
		HalfOpenMaxRequests: 2,
	})

	// Trip open
	_ = cb.Allow()
	cb.RecordFailure()
	time.Sleep(20 * time.Millisecond)

	// Transition to half-open + succeed
	_ = cb.Allow()
	cb.RecordSuccess()
	_ = cb.Allow()
	cb.RecordSuccess()

	if cb.State() != circuitbreaker.StateClosed {
		t.Fatalf("expected closed after %d successes in half-open, got %s", 2, cb.State())
	}
}

func TestBreaker_HalfOpenToOpenOnFailure(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 1,
		Timeout:          10 * time.Millisecond,
	})

	// Trip open
	_ = cb.Allow()
	cb.RecordFailure()
	time.Sleep(20 * time.Millisecond)

	// Transition to half-open
	_ = cb.Allow()
	cb.RecordFailure() // any failure in half-open → back to open

	if cb.State() != circuitbreaker.StateOpen {
		t.Fatalf("expected open after failure in half-open, got %s", cb.State())
	}
}

func TestBreaker_HalfOpenConcurrencyLimit(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold:    1,
		Timeout:             10 * time.Millisecond,
		HalfOpenMaxRequests: 1,
	})

	// Trip open
	_ = cb.Allow()
	cb.RecordFailure()
	time.Sleep(20 * time.Millisecond)

	// First request in half-open should succeed
	if err := cb.Allow(); err != nil {
		t.Fatal("first half-open request should succeed")
	}

	// Second should be rejected (only 1 allowed)
	if err := cb.Allow(); err == nil {
		t.Fatal("second half-open request should be rejected")
	}

	// Complete the first
	cb.RecordSuccess()
}

// ============================
// Counters Tests
// ============================

func TestBreaker_Counters(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 10,
		Timeout:          time.Hour,
	})

	_ = cb.Allow()
	cb.RecordFailure()
	_ = cb.Allow()
	cb.RecordFailure()
	_ = cb.Allow()
	cb.RecordFailure()

	failures, successes := cb.Counters()
	if failures != 3 {
		t.Fatalf("expected 3 failures, got %d", failures)
	}
	if successes != 0 {
		t.Fatalf("expected 0 successes, got %d", successes)
	}
}

// ============================
// Reset Tests
// ============================

func TestBreaker_Reset(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 1,
		Timeout:          time.Hour,
	})

	_ = cb.Allow()
	cb.RecordFailure()

	if cb.State() != circuitbreaker.StateOpen {
		t.Fatal("should be open")
	}

	cb.Reset()

	if cb.State() != circuitbreaker.StateClosed {
		t.Fatal("should be closed after reset")
	}

	if err := cb.Allow(); err != nil {
		t.Fatalf("should allow after reset: %v", err)
	}
}

// ============================
// Callback Tests
// ============================

func TestBreaker_OnStateChange(t *testing.T) {
	var transitions []string
	var mu sync.Mutex

	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 1,
		Timeout:          10 * time.Millisecond,
		OnStateChange: func(from, to circuitbreaker.State) {
			mu.Lock()
			transitions = append(transitions, from.String()+"→"+to.String())
			mu.Unlock()
		},
	})

	// closed → open
	_ = cb.Allow()
	cb.RecordFailure()

	// open → half-open
	time.Sleep(20 * time.Millisecond)
	_ = cb.Allow()

	// half-open → open (failure)
	cb.RecordFailure()

	// Wait for async callbacks
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	if len(transitions) < 2 {
		t.Fatalf("expected at least 2 transitions, got %d: %v", len(transitions), transitions)
	}
}

// ============================
// Concurrent Safety Tests
// ============================

func TestBreaker_ConcurrentAllowAndRecord(t *testing.T) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold:    5,
		SuccessThreshold:    2,
		Timeout:             5 * time.Millisecond,
		HalfOpenMaxRequests: 3,
	})

	var wg sync.WaitGroup
	const workers = 100

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				err := cb.Allow()
				if err == nil {
					if j%3 == 0 {
						cb.RecordFailure()
					} else {
						cb.RecordSuccess()
					}
				}
				// Occasionally allow time-based transitions
				if j%20 == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		}(i)
	}

	wg.Wait()

	// Should not panic, state should be valid
	s := cb.State()
	if s != circuitbreaker.StateClosed && s != circuitbreaker.StateOpen && s != circuitbreaker.StateHalfOpen {
		t.Fatalf("invalid state: %s", s)
	}
}

// ============================
// IsCircuitOpen Tests
// ============================

func TestIsCircuitOpen(t *testing.T) {
	if !circuitbreaker.IsCircuitOpen(circuitbreaker.ErrCircuitOpen) {
		t.Fatal("ErrCircuitOpen should be detected")
	}
	if circuitbreaker.IsCircuitOpen(nil) {
		t.Fatal("nil should not be circuit open")
	}
}

// ============================
// Benchmarks
// ============================

func BenchmarkBreaker_Allow_Closed(b *testing.B) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 1000000,
	})

	b.ResetTimer()
	for b.Loop() {
		_ = cb.Allow()
		cb.RecordSuccess()
	}
}

func BenchmarkBreaker_Allow_Parallel(b *testing.B) {
	cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
		FailureThreshold: 1000000,
	})

	var counter atomic.Int64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = cb.Allow()
			if counter.Add(1)%10 == 0 {
				cb.RecordFailure()
			} else {
				cb.RecordSuccess()
			}
		}
	})
}
