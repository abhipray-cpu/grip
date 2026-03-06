package dynconfig_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/internal/dynconfig"
)

// ============================
// Value Basic Tests
// ============================

func TestValue_InitialValue(t *testing.T) {
	v := dynconfig.NewValue(42)
	if v.Get() != 42 {
		t.Fatalf("expected 42, got %d", v.Get())
	}
}

func TestValue_Set(t *testing.T) {
	v := dynconfig.NewValue("hello")
	v.Set("world")
	if v.Get() != "world" {
		t.Fatalf("expected 'world', got %q", v.Get())
	}
}

func TestValue_SetMultipleTimes(t *testing.T) {
	v := dynconfig.NewValue(0)
	for i := 1; i <= 100; i++ {
		v.Set(i)
	}
	if v.Get() != 100 {
		t.Fatalf("expected 100, got %d", v.Get())
	}
}

// ============================
// Type Tests
// ============================

func TestValue_StringType(t *testing.T) {
	v := dynconfig.NewValue("initial")
	v.Set("updated")
	if v.Get() != "updated" {
		t.Fatal("string type failed")
	}
}

func TestValue_DurationType(t *testing.T) {
	v := dynconfig.NewValue(5 * time.Second)
	v.Set(10 * time.Second)
	if v.Get() != 10*time.Second {
		t.Fatal("duration type failed")
	}
}

type testPolicy struct {
	MaxRetries int
	Timeout    time.Duration
}

func TestValue_StructType(t *testing.T) {
	v := dynconfig.NewValue(testPolicy{MaxRetries: 3, Timeout: time.Second})
	v.Set(testPolicy{MaxRetries: 5, Timeout: 2 * time.Second})

	got := v.Get()
	if got.MaxRetries != 5 || got.Timeout != 2*time.Second {
		t.Fatalf("expected {5, 2s}, got %+v", got)
	}
}

// ============================
// OnChange Tests
// ============================

func TestValue_OnChange(t *testing.T) {
	v := dynconfig.NewValue(0)

	var oldVal, newVal int
	var called atomic.Bool

	v.OnChange(func(old, new int) {
		oldVal = old
		newVal = new
		called.Store(true)
	})

	v.Set(42)

	// Wait for async callback
	time.Sleep(50 * time.Millisecond)

	if !called.Load() {
		t.Fatal("OnChange should have been called")
	}
	if oldVal != 0 {
		t.Fatalf("expected old=0, got %d", oldVal)
	}
	if newVal != 42 {
		t.Fatalf("expected new=42, got %d", newVal)
	}
}

func TestValue_MultipleListeners(t *testing.T) {
	v := dynconfig.NewValue("a")

	var count atomic.Int32

	for i := 0; i < 3; i++ {
		v.OnChange(func(_, _ string) {
			count.Add(1)
		})
	}

	v.Set("b")
	time.Sleep(50 * time.Millisecond)

	if count.Load() != 3 {
		t.Fatalf("expected 3 callbacks, got %d", count.Load())
	}
}

func TestValue_OnChangePanicRecovery(t *testing.T) {
	v := dynconfig.NewValue(0)

	v.OnChange(func(_, _ int) {
		panic("listener panic")
	})

	// Should not panic
	v.Set(1)
	time.Sleep(50 * time.Millisecond)

	if v.Get() != 1 {
		t.Fatal("value should be updated despite callback panic")
	}
}

// ============================
// Concurrent Tests
// ============================

func TestValue_ConcurrentReadWrite(t *testing.T) {
	v := dynconfig.NewValue(0)

	var wg sync.WaitGroup
	const writers = 10
	const readers = 50
	const iterations = 100

	// Writers
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				v.Set(id*iterations + j)
			}
		}(i)
	}

	// Readers
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				_ = v.Get()
			}
		}()
	}

	wg.Wait()

	// Should not panic, value should be some valid int
	_ = v.Get()
}

func TestValue_ConcurrentWithListeners(t *testing.T) {
	v := dynconfig.NewValue(0)
	var callCount atomic.Int64

	v.OnChange(func(_, _ int) {
		callCount.Add(1)
	})

	var wg sync.WaitGroup
	const writers = 20

	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(val int) {
			defer wg.Done()
			v.Set(val)
		}(i)
	}

	wg.Wait()
	time.Sleep(100 * time.Millisecond)

	if callCount.Load() != int64(writers) {
		t.Fatalf("expected %d callbacks, got %d", writers, callCount.Load())
	}
}

// ============================
// Snapshot Tests
// ============================

func TestSnapshot_RegisterAndCapture(t *testing.T) {
	v1 := dynconfig.NewValue(42)
	v2 := dynconfig.NewValue("hello")

	snap := dynconfig.NewSnapshot()
	snap.Register("limit", func() any { return v1.Get() })
	snap.Register("mode", func() any { return v2.Get() })

	captured := snap.Capture()
	if captured["limit"] != 42 {
		t.Fatalf("expected limit=42, got %v", captured["limit"])
	}
	if captured["mode"] != "hello" {
		t.Fatalf("expected mode='hello', got %v", captured["mode"])
	}

	// Update values
	v1.Set(100)
	v2.Set("world")

	captured = snap.Capture()
	if captured["limit"] != 100 {
		t.Fatalf("expected limit=100 after update, got %v", captured["limit"])
	}
	if captured["mode"] != "world" {
		t.Fatalf("expected mode='world' after update, got %v", captured["mode"])
	}
}

func TestSnapshot_Empty(t *testing.T) {
	snap := dynconfig.NewSnapshot()
	captured := snap.Capture()
	if len(captured) != 0 {
		t.Fatalf("expected empty capture, got %d entries", len(captured))
	}
}

// ============================
// Benchmarks
// ============================

func BenchmarkValue_Get(b *testing.B) {
	v := dynconfig.NewValue(42)
	b.ResetTimer()
	for b.Loop() {
		_ = v.Get()
	}
}

func BenchmarkValue_Set(b *testing.B) {
	v := dynconfig.NewValue(0)
	b.ResetTimer()
	for b.Loop() {
		v.Set(b.N)
	}
}

func BenchmarkValue_GetParallel(b *testing.B) {
	v := dynconfig.NewValue(42)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = v.Get()
		}
	})
}
