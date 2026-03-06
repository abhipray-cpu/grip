package execution

import (
	"context"
	"testing"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
)

/*
===========================================================
 BENCHMARKS — Execution Pipeline
===========================================================

Measures the overhead of individual pipeline stages:
  - Admission decision resolution
  - Admission controller (acquire/release)
  - Full executor pipeline (deadline → admission → context → run)

Run:
  go test -bench=. -benchmem -count=5 ./internal/execution/
*/

// ---- Admission Layer ----

// BenchmarkAdmission_ResolveDecision measures the cost of
// evaluating admission policy — a pure function.
func BenchmarkAdmission_ResolveDecision(b *testing.B) {
	g := core.ExecutionGuarantees{
		AdmissionMode: core.AdmissionSoftAllow,
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = admission.ResolveDecision(g)
	}
}

// BenchmarkAdmission_TryAcquireRelease measures the cost of
// a semaphore acquire + release cycle (the admission gate).
func BenchmarkAdmission_TryAcquireRelease(b *testing.B) {
	limiter := admission.NewLimiter(1000)

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		if limiter.TryAcquire() {
			limiter.Release()
		}
	}
}

// BenchmarkAdmission_FullCycle measures admit → done for
// the complete admission controller.
func BenchmarkAdmission_FullCycle(b *testing.B) {
	ctrl := admission.NewController(admission.NewLimiter(1000))

	exec := core.Execution{
		Ctx: context.Background(),
		Guarantees: core.ExecutionGuarantees{
			AdmissionMode: core.AdmissionSoftAllow,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		acquired, _ := ctrl.Admit(exec)
		ctrl.Done(acquired)
	}
}

// ---- Executor ----

// BenchmarkExecutor_NoopHandler measures the full executor
// pipeline with a trivial handler.
func BenchmarkExecutor_NoopHandler(b *testing.B) {
	ctrl := admission.NewController(admission.NewLimiter(-1)) // unlimited
	shutdown := &noopShutdown{}

	exec := NewExecutor(ctrl, shutdown)

	execution := core.Execution{
		Ctx: context.Background(),
		Guarantees: core.ExecutionGuarantees{
			AdmissionMode:  core.AdmissionSoftAllow,
			DeadlinePolicy: core.DeadlineBeforeAdmission,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = exec.Execute(execution, func(ctx context.Context) error {
			return nil
		})
	}
}

// BenchmarkExecutor_Parallel measures executor under concurrent load.
func BenchmarkExecutor_Parallel(b *testing.B) {
	ctrl := admission.NewController(admission.NewLimiter(-1))
	shutdown := &noopShutdown{}

	exec := NewExecutor(ctrl, shutdown)

	execution := core.Execution{
		Guarantees: core.ExecutionGuarantees{
			AdmissionMode:  core.AdmissionSoftAllow,
			DeadlinePolicy: core.DeadlineBeforeAdmission,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		for pb.Next() {
			e := execution
			e.Ctx = ctx
			_ = exec.Execute(e, func(ctx context.Context) error {
				return nil
			})
		}
	})
}

// ---- helpers ----

type noopShutdown struct{}

func (n *noopShutdown) BeginShutdown() {}
func (n *noopShutdown) Done() <-chan struct{} {
	// Never closed — server is always running during benchmarks.
	return make(chan struct{})
}
