package loadshed_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/abhipray-cpu/grip/internal/loadshed"
)

// ============================
// Priority Tests
// ============================

func TestPriority_String(t *testing.T) {
	tests := []struct {
		p    loadshed.Priority
		want string
	}{
		{loadshed.PriorityCritical, "critical"},
		{loadshed.PriorityHigh, "high"},
		{loadshed.PriorityNormal, "normal"},
		{loadshed.PriorityLow, "low"},
		{loadshed.PriorityBestEffort, "best-effort"},
		{loadshed.Priority(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.p.String(); got != tt.want {
			t.Errorf("Priority(%d).String() = %q, want %q", tt.p, got, tt.want)
		}
	}
}

// ============================
// Context Priority Tests
// ============================

func TestPriorityFromContext_Default(t *testing.T) {
	ctx := context.Background()
	if got := loadshed.PriorityFromContext(ctx); got != loadshed.PriorityNormal {
		t.Fatalf("expected PriorityNormal, got %s", got)
	}
}

func TestPriorityFromContext_Set(t *testing.T) {
	ctx := loadshed.WithPriority(context.Background(), loadshed.PriorityCritical)
	if got := loadshed.PriorityFromContext(ctx); got != loadshed.PriorityCritical {
		t.Fatalf("expected PriorityCritical, got %s", got)
	}
}

// ============================
// Shedder Basic Tests
// ============================

func TestShedder_AdmitUnderCapacity(t *testing.T) {
	s := loadshed.NewShedder(loadshed.Config{
		Capacity: 100,
	})

	if err := s.Admit(loadshed.PriorityNormal); err != nil {
		t.Fatalf("should admit under capacity: %v", err)
	}
	defer s.Done()
}

func TestShedder_ShedLowPriorityFirst(t *testing.T) {
	s := loadshed.NewShedder(loadshed.Config{
		Capacity: 10,
		PriorityThresholds: map[loadshed.Priority]int{
			loadshed.PriorityCritical:   100,
			loadshed.PriorityHigh:       80,
			loadshed.PriorityNormal:     60,
			loadshed.PriorityLow:        30,
			loadshed.PriorityBestEffort: 10,
		},
	})

	// Fill to 40% (4 of 10)
	for i := 0; i < 4; i++ {
		if err := s.Admit(loadshed.PriorityCritical); err != nil {
			t.Fatalf("critical should be admitted: %v", err)
		}
	}

	// At 40%, BestEffort (threshold=10%) should be shed
	if err := s.Admit(loadshed.PriorityBestEffort); err == nil {
		t.Fatal("best-effort should be shed at 40% utilization")
	}

	// At 40%, Low (threshold=30%) should be shed
	if err := s.Admit(loadshed.PriorityLow); err == nil {
		t.Fatal("low should be shed at 40% utilization")
	}

	// At 40%, Normal (threshold=60%) should be admitted
	if err := s.Admit(loadshed.PriorityNormal); err != nil {
		t.Fatalf("normal should be admitted at 40%%: %v", err)
	}
	s.Done() // release the normal slot

	// At 40%, High (threshold=80%) should be admitted
	if err := s.Admit(loadshed.PriorityHigh); err != nil {
		t.Fatalf("high should be admitted at 40%%: %v", err)
	}
	s.Done()

	// At 40%, Critical (threshold=100%) should be admitted
	if err := s.Admit(loadshed.PriorityCritical); err != nil {
		t.Fatalf("critical should always be admitted: %v", err)
	}
	s.Done()
}

func TestShedder_CriticalAlwaysAdmitted(t *testing.T) {
	s := loadshed.NewShedder(loadshed.Config{
		Capacity: 5,
	})

	// Fill to 80% (4 of 5)
	for i := 0; i < 4; i++ {
		if err := s.Admit(loadshed.PriorityCritical); err != nil {
			t.Fatalf("critical fill should succeed: %v", err)
		}
	}

	// Critical should still be admitted at 80%
	if err := s.Admit(loadshed.PriorityCritical); err != nil {
		t.Fatalf("critical should be admitted at 80%%: %v", err)
	}
	s.Done()
}

func TestShedder_AdmitFromContext(t *testing.T) {
	s := loadshed.NewShedder(loadshed.Config{
		Capacity: 10,
	})

	// Fill to 70%
	for i := 0; i < 7; i++ {
		_ = s.Admit(loadshed.PriorityCritical)
	}

	ctx := loadshed.WithPriority(context.Background(), loadshed.PriorityNormal)
	// Normal threshold is 60%, utilization is 70% → shed
	if err := s.AdmitFromContext(ctx); err == nil {
		t.Fatal("should shed normal at 70% utilization")
	}

	ctx = loadshed.WithPriority(context.Background(), loadshed.PriorityCritical)
	if err := s.AdmitFromContext(ctx); err != nil {
		t.Fatalf("critical should be admitted: %v", err)
	}
	s.Done()
}

// ============================
// Utilization & Inflight Tests
// ============================

func TestShedder_Utilization(t *testing.T) {
	s := loadshed.NewShedder(loadshed.Config{Capacity: 10})

	_ = s.Admit(loadshed.PriorityCritical)
	_ = s.Admit(loadshed.PriorityCritical)

	util := s.Utilization()
	if util < 19.9 || util > 20.1 {
		t.Fatalf("expected ~20%% utilization, got %.1f%%", util)
	}

	if s.Inflight() != 2 {
		t.Fatalf("expected 2 inflight, got %d", s.Inflight())
	}

	s.Done()
	if s.Inflight() != 1 {
		t.Fatalf("expected 1 inflight after Done, got %d", s.Inflight())
	}
}

// ============================
// IsLoadShed Tests
// ============================

func TestIsLoadShed(t *testing.T) {
	if !loadshed.IsLoadShed(loadshed.ErrLoadShed) {
		t.Fatal("should detect ErrLoadShed")
	}
	if loadshed.IsLoadShed(nil) {
		t.Fatal("nil should not be load shed")
	}
	if loadshed.IsLoadShed(context.Canceled) {
		t.Fatal("context.Canceled should not be load shed")
	}
}

// ============================
// OnShed Callback Tests
// ============================

func TestShedder_OnShed(t *testing.T) {
	var shedPriority loadshed.Priority
	var shedUtil float64
	var called atomic.Bool

	s := loadshed.NewShedder(loadshed.Config{
		Capacity: 10,
		OnShed: func(p loadshed.Priority, util float64) {
			shedPriority = p
			shedUtil = util
			called.Store(true)
		},
	})

	// Fill to 70%
	for i := 0; i < 7; i++ {
		_ = s.Admit(loadshed.PriorityCritical)
	}

	// Normal should be shed
	_ = s.Admit(loadshed.PriorityNormal)

	if !called.Load() {
		t.Fatal("OnShed should have been called")
	}
	if shedPriority != loadshed.PriorityNormal {
		t.Fatalf("expected PriorityNormal in callback, got %s", shedPriority)
	}
	if shedUtil < 69.9 {
		t.Fatalf("expected ~70%% utilization in callback, got %.1f%%", shedUtil)
	}
}

func TestShedder_OnShedPanicRecovery(t *testing.T) {
	s := loadshed.NewShedder(loadshed.Config{
		Capacity: 5,
		OnShed: func(_ loadshed.Priority, _ float64) {
			panic("callback panic")
		},
	})

	// Fill to 80%
	for i := 0; i < 4; i++ {
		_ = s.Admit(loadshed.PriorityCritical)
	}

	// Should not panic even though callback panics
	err := s.Admit(loadshed.PriorityBestEffort)
	if err == nil {
		t.Fatal("should be shed")
	}
}

// ============================
// Concurrent Tests
// ============================

func TestShedder_ConcurrentAdmitAndDone(t *testing.T) {
	s := loadshed.NewShedder(loadshed.Config{Capacity: 100})

	var wg sync.WaitGroup
	const workers = 200

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				p := loadshed.Priority(j % 5)
				if err := s.Admit(p); err == nil {
					s.Done()
				}
			}
		}()
	}

	wg.Wait()

	if s.Inflight() != 0 {
		t.Fatalf("expected 0 inflight after all done, got %d", s.Inflight())
	}
}

// ============================
// Benchmarks
// ============================

func BenchmarkShedder_Admit(b *testing.B) {
	s := loadshed.NewShedder(loadshed.Config{Capacity: 1000000})

	b.ResetTimer()
	for b.Loop() {
		if err := s.Admit(loadshed.PriorityNormal); err == nil {
			s.Done()
		}
	}
}

func BenchmarkShedder_Admit_Parallel(b *testing.B) {
	s := loadshed.NewShedder(loadshed.Config{Capacity: 1000000})

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := s.Admit(loadshed.PriorityNormal); err == nil {
				s.Done()
			}
		}
	})
}
