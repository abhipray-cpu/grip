package healthcheck_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/internal/healthcheck"
)

// ============================
// Status String Tests
// ============================

func TestStatus_String(t *testing.T) {
	tests := []struct {
		s    healthcheck.Status
		want string
	}{
		{healthcheck.StatusServing, "SERVING"},
		{healthcheck.StatusNotServing, "NOT_SERVING"},
		{healthcheck.StatusUnknown, "UNKNOWN"},
		{healthcheck.Status(99), "UNKNOWN"},
	}

	for _, tt := range tests {
		if got := tt.s.String(); got != tt.want {
			t.Errorf("Status(%d).String() = %q, want %q", tt.s, got, tt.want)
		}
	}
}

// ============================
// Checker Basic Tests
// ============================

func TestChecker_InitialOverall(t *testing.T) {
	c := healthcheck.NewChecker()
	if c.Overall() != healthcheck.StatusServing {
		t.Fatal("new checker should be serving")
	}
}

func TestChecker_RegisterAndCheck(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("db", func(ctx context.Context) error {
		return nil // healthy
	})

	results := c.RunChecks(context.Background())
	if results["db"] != healthcheck.StatusServing {
		t.Fatalf("db should be serving, got %s", results["db"])
	}
	if c.Overall() != healthcheck.StatusServing {
		t.Fatal("overall should be serving")
	}
}

func TestChecker_UnhealthyComponent(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("db", func(ctx context.Context) error {
		return errors.New("connection refused")
	})

	results := c.RunChecks(context.Background())
	if results["db"] != healthcheck.StatusNotServing {
		t.Fatalf("db should be not-serving, got %s", results["db"])
	}
	if c.Overall() != healthcheck.StatusNotServing {
		t.Fatalf("overall should be not-serving, got %s", c.Overall())
	}
}

func TestChecker_MixedHealth(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("db", func(ctx context.Context) error {
		return nil
	})
	c.Register("cache", func(ctx context.Context) error {
		return errors.New("timeout")
	})

	results := c.RunChecks(context.Background())
	if results["db"] != healthcheck.StatusServing {
		t.Fatal("db should be serving")
	}
	if results["cache"] != healthcheck.StatusNotServing {
		t.Fatal("cache should be not-serving")
	}
	if c.Overall() != healthcheck.StatusNotServing {
		t.Fatal("overall should be not-serving when any component is unhealthy")
	}
}

// ============================
// Manual Status Tests
// ============================

func TestChecker_SetStatus(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("service", nil) // no check function

	if c.GetStatus("service") != healthcheck.StatusUnknown {
		t.Fatal("initial status should be unknown")
	}

	c.SetStatus("service", healthcheck.StatusServing)
	if c.GetStatus("service") != healthcheck.StatusServing {
		t.Fatal("should be serving after SetStatus")
	}

	c.SetStatus("service", healthcheck.StatusNotServing)
	if c.GetStatus("service") != healthcheck.StatusNotServing {
		t.Fatal("should be not-serving after SetStatus")
	}

	if c.Overall() != healthcheck.StatusNotServing {
		t.Fatal("overall should reflect not-serving")
	}
}

func TestChecker_SetStatusUnregistered(t *testing.T) {
	c := healthcheck.NewChecker()
	// Should not panic
	c.SetStatus("nonexistent", healthcheck.StatusServing)
}

func TestChecker_GetStatusUnregistered(t *testing.T) {
	c := healthcheck.NewChecker()
	if c.GetStatus("nonexistent") != healthcheck.StatusUnknown {
		t.Fatal("unregistered component should return unknown")
	}
}

// ============================
// Panic Recovery Tests
// ============================

func TestChecker_PanickingCheck(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("panicky", func(ctx context.Context) error {
		panic("check panic")
	})

	// Should not panic
	results := c.RunChecks(context.Background())
	if results["panicky"] != healthcheck.StatusNotServing {
		t.Fatalf("panicking check should be not-serving, got %s", results["panicky"])
	}
}

// ============================
// ComponentNames Tests
// ============================

func TestChecker_ComponentNames(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("db", nil)
	c.Register("cache", nil)
	c.Register("queue", nil)

	names := c.ComponentNames()
	if len(names) != 3 {
		t.Fatalf("expected 3 components, got %d", len(names))
	}

	nameSet := make(map[string]bool)
	for _, n := range names {
		nameSet[n] = true
	}
	for _, expected := range []string{"db", "cache", "queue"} {
		if !nameSet[expected] {
			t.Fatalf("missing component: %s", expected)
		}
	}
}

// ============================
// Context Cancellation Tests
// ============================

func TestChecker_ContextCancellation(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("slow", func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
			return nil
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	results := c.RunChecks(ctx)
	if results["slow"] != healthcheck.StatusNotServing {
		t.Fatalf("timed out check should be not-serving, got %s", results["slow"])
	}
}

// ============================
// Concurrent Tests
// ============================

func TestChecker_ConcurrentRunChecks(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("db", func(ctx context.Context) error {
		return nil
	})
	c.Register("cache", func(ctx context.Context) error {
		return nil
	})

	var wg sync.WaitGroup
	const workers = 50

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results := c.RunChecks(context.Background())
			for _, status := range results {
				if status != healthcheck.StatusServing {
					t.Errorf("expected serving, got %s", status)
				}
			}
		}()
	}

	wg.Wait()
}

func TestChecker_ConcurrentSetAndGet(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("service", nil)

	var wg sync.WaitGroup
	const workers = 100

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				c.SetStatus("service", healthcheck.StatusServing)
			} else {
				c.SetStatus("service", healthcheck.StatusNotServing)
			}
			_ = c.GetStatus("service")
			_ = c.Overall()
		}(i)
	}

	wg.Wait()

	// Should not panic, state should be valid
	s := c.GetStatus("service")
	if s != healthcheck.StatusServing && s != healthcheck.StatusNotServing {
		t.Fatalf("invalid status: %s", s)
	}
}

// ============================
// Overall with Unknown Tests
// ============================

func TestChecker_OverallWithUnknown(t *testing.T) {
	c := healthcheck.NewChecker()
	c.Register("known", func(ctx context.Context) error { return nil })
	c.Register("unknown", nil) // stays StatusUnknown

	c.RunChecks(context.Background())

	if c.Overall() != healthcheck.StatusUnknown {
		t.Fatalf("overall should be unknown when any component is unknown, got %s", c.Overall())
	}
}

// ============================
// Recovery After Failure Tests
// ============================

func TestChecker_RecoveryAfterFailure(t *testing.T) {
	healthy := true
	c := healthcheck.NewChecker()
	c.Register("db", func(ctx context.Context) error {
		if !healthy {
			return errors.New("down")
		}
		return nil
	})

	// Initially healthy
	c.RunChecks(context.Background())
	if c.Overall() != healthcheck.StatusServing {
		t.Fatal("should be serving initially")
	}

	// Mark unhealthy
	healthy = false
	c.RunChecks(context.Background())
	if c.Overall() != healthcheck.StatusNotServing {
		t.Fatal("should be not-serving after failure")
	}

	// Recover
	healthy = true
	c.RunChecks(context.Background())
	if c.Overall() != healthcheck.StatusServing {
		t.Fatal("should recover to serving")
	}
}

// ============================
// Benchmarks
// ============================

func BenchmarkChecker_RunChecks(b *testing.B) {
	c := healthcheck.NewChecker()
	for i := 0; i < 5; i++ {
		c.Register("comp"+string(rune('0'+i)), func(ctx context.Context) error {
			return nil
		})
	}

	ctx := context.Background()
	b.ResetTimer()
	for b.Loop() {
		c.RunChecks(ctx)
	}
}
