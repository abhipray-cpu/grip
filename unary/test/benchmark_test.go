package unarytest

import (
	"context"
	"testing"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/supervisor"
	"github.com/abhipray-cpu/grip/unary"
)

/*
===========================================================
 BENCHMARKS — Unary RPC Pipeline
===========================================================

Measures the overhead added by the GRIP pipeline
(admission → execution → supervision → handler).

Run:
  go test -bench=. -benchmem -count=5 ./unary/test/
*/

// BenchmarkUnary_NoopHandler measures the full GRIP pipeline
// overhead with a handler that does nothing. This is the pure
// framework cost per RPC.
func BenchmarkUnary_NoopHandler(b *testing.B) {
	u := unary.New()

	ctx := context.Background()
	exec := core.Execution{
		Ctx: ctx,
		Guarantees: core.ExecutionGuarantees{
			AdmissionMode:  core.AdmissionSoftAllow,
			DeadlinePolicy: core.DeadlineBeforeAdmission,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = u.Execute(ctx, exec, func(ctx context.Context) error {
			return nil
		})
	}
}

// BenchmarkUnary_NoopHandler_Parallel measures the full pipeline
// under concurrent load, reflecting real gRPC server behavior.
func BenchmarkUnary_NoopHandler_Parallel(b *testing.B) {
	u := unary.New()

	exec := core.Execution{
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
			e := exec
			e.Ctx = ctx
			_ = u.Execute(ctx, e, func(ctx context.Context) error {
				return nil
			})
		}
	})
}

// BenchmarkUnary_WithAdmissionLimit measures pipeline overhead
// when admission limiting is active (bounded concurrency).
func BenchmarkUnary_WithAdmissionLimit(b *testing.B) {
	u := unary.New(
		unary.WithAdmissionLimiter(admission.NewLimiter(100)),
	)

	ctx := context.Background()
	exec := core.Execution{
		Ctx: ctx,
		Guarantees: core.ExecutionGuarantees{
			AdmissionMode:  core.AdmissionSoftAllow,
			DeadlinePolicy: core.DeadlineBeforeAdmission,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = u.Execute(ctx, exec, func(ctx context.Context) error {
			return nil
		})
	}
}

// BenchmarkUnary_WithRetry measures the cost of supervisor
// retry infrastructure even when no retries occur.
func BenchmarkUnary_WithRetry(b *testing.B) {
	u := unary.New(
		unary.WithSupervisorPolicy(supervisor.SupervisorPolicy{
			Retry: supervisor.RetryPolicy{
				MaxRetries:   3,
				RetryOnError: true,
				RetryOnPanic: true,
			},
			Restart:    supervisor.RestartOnFailure,
			Escalation: supervisor.DefaultSupervisorPolicy().Escalation,
			Backoff:    supervisor.DefaultSupervisorPolicy().Backoff,
		}),
	)

	ctx := context.Background()
	exec := core.Execution{
		Ctx: ctx,
		Guarantees: core.ExecutionGuarantees{
			AdmissionMode:  core.AdmissionSoftAllow,
			DeadlinePolicy: core.DeadlineBeforeAdmission,
		},
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		// Handler succeeds on first try — measures retry infra overhead only
		_ = u.Execute(ctx, exec, func(ctx context.Context) error {
			return nil
		})
	}
}

// BenchmarkBaseline_RawFunctionCall measures a raw function call
// with no framework overhead, for comparison.
func BenchmarkBaseline_RawFunctionCall(b *testing.B) {
	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = func(ctx context.Context) error {
			return nil
		}(ctx)
	}
}
