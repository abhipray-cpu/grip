package lifecycle

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
)

func TestShutdown_Basic(t *testing.T) {
	tests := []struct {
		name   string
		source core.CancellationSource
	}{
		{"client cancel", core.SourceClientCancel},
		{"server shutdown", core.SourceServerShutdown},
		{"deadline", core.SourceDeadlineExceeded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := NewShutdown()

			s.Initiate(tt.source, 0)

			select {
			case <-s.Context().Done():
			default:
				t.Fatal("shutdown context not cancelled")
			}

			if s.Reason() != tt.source {
				t.Fatalf("expected %v, got %v", tt.source, s.Reason())
			}
		})
	}
}

func TestShutdown_HooksRunOnce(t *testing.T) {
	s := NewShutdown()

	var calls atomic.Int32

	s.RegisterHook(func(ctx context.Context) {
		calls.Add(1)
	})

	s.Initiate(core.SourceServerShutdown, 0)
	s.Initiate(core.SourceClientCancel, 0)

	if calls.Load() != 1 {
		t.Fatalf("expected hook once, got %d", calls.Load())
	}
}

func TestShutdown_LIFOOrder(t *testing.T) {
	s := NewShutdown()

	var order []int
	var mu sync.Mutex

	s.RegisterHook(func(ctx context.Context) {
		mu.Lock()
		order = append(order, 1)
		mu.Unlock()
	})

	s.RegisterHook(func(ctx context.Context) {
		mu.Lock()
		order = append(order, 2)
		mu.Unlock()
	})

	s.Initiate(core.SourceServerShutdown, 0)

	if len(order) != 2 || order[0] != 2 || order[1] != 1 {
		t.Fatalf("expected LIFO [2,1], got %v", order)
	}
}

func TestShutdown_HookPanicIsIsolated(t *testing.T) {
	s := NewShutdown()

	var ran atomic.Int32

	s.RegisterHook(func(ctx context.Context) {
		panic("boom")
	})

	s.RegisterHook(func(ctx context.Context) {
		ran.Add(1)
	})

	s.Initiate(core.SourceServerShutdown, 0)

	if ran.Load() != 1 {
		t.Fatal("panic hook prevented other hooks")
	}
}

func TestShutdown_TimeoutStopsHooks(t *testing.T) {
	s := NewShutdown()

	blocked := make(chan struct{})

	s.RegisterHook(func(ctx context.Context) {
		<-ctx.Done()
		close(blocked)
	})

	start := time.Now()
	s.Initiate(core.SourceServerShutdown, 20*time.Millisecond)

	<-blocked

	if time.Since(start) > 200*time.Millisecond {
		t.Fatal("shutdown exceeded timeout")
	}
}

func TestShutdown_ReasonImmutable(t *testing.T) {
	s := NewShutdown()

	s.Initiate(core.SourceClientCancel, 0)
	s.Initiate(core.SourceServerShutdown, 0)

	if s.Reason() != core.SourceClientCancel {
		t.Fatal("shutdown reason mutated")
	}
}

func TestShutdown_ConcurrentInitiate(t *testing.T) {
	s := NewShutdown()

	var hooks atomic.Int32
	s.RegisterHook(func(ctx context.Context) {
		hooks.Add(1)
	})

	const goroutines = 100
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			s.Initiate(core.SourceInternalError, time.Second)
		}()
	}

	wg.Wait()

	if hooks.Load() != 1 {
		t.Fatalf("expected hook once, got %d", hooks.Load())
	}
}

func TestShutdown_ContextConcurrentReaders(t *testing.T) {
	s := NewShutdown()

	const readers = 1000
	var wg sync.WaitGroup
	wg.Add(readers)

	for i := 0; i < readers; i++ {
		go func() {
			defer wg.Done()
			select {
			case <-s.Context().Done():
			default:
			}
		}()
	}

	s.Initiate(core.SourceServerShutdown, 0)
	wg.Wait()
}
