package supervisortest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
	"github.com/abhipray-cpu/grip/internal/execution"
	"github.com/abhipray-cpu/grip/supervisor"
)

/*
=================================================
 Helpers
=================================================
*/

func mustFinish(t *testing.T, d time.Duration, fn func()) {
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

/*
=================================================
 1. Lifecycle semantics
=================================================
*/

func TestSupervisor_Lifecycle(t *testing.T) {
	tests := []struct {
		name       string
		result     execution.Result
		expectKind supervisor.FailureKind
	}{
		{
			name:       "success",
			result:     execution.Result{Completed: true},
			expectKind: supervisor.FailureSuccess,
		},
		{
			name: "error",
			result: execution.Result{
				Completed: false,
				Err:       errors.New("boom"),
			},
			expectKind: supervisor.FailureErr,
		},
		{
			name: "panic",
			result: execution.Result{
				Completed: false,
				Kind:      ierrors.KindPanic,
			},
			expectKind: supervisor.FailurePanic,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var starts, success, failure atomic.Int32

			hooks := supervisor.Hooks{
				OnStart:   func(context.Context) { starts.Add(1) },
				OnSuccess: func(context.Context) { success.Add(1) },
				OnFailure: func(_ context.Context, k supervisor.FailureKind) {
					if k != tt.expectKind {
						t.Fatalf("expected %v got %v", tt.expectKind, k)
					}
					failure.Add(1)
				},
			}

			runner := &fakeRunner{results: []execution.Result{tt.result}}
			s := supervisor.NewSupervisor(runner, supervisor.DefaultSupervisorPolicy(), hooks)

			mustFinish(t, 500*time.Millisecond, func() {
				_ = s.Run(
					context.Background(),
					core.Execution{Ctx: context.Background()},
					func(context.Context) error { return nil },
				)
			})

			if starts.Load() != 1 {
				t.Fatalf("expected 1 start, got %d", starts.Load())
			}

			if tt.expectKind == supervisor.FailureSuccess {
				if success.Load() != 1 || failure.Load() != 0 {
					t.Fatalf("success=%d failure=%d", success.Load(), failure.Load())
				}
			} else if failure.Load() != 1 {
				t.Fatalf("expected exactly one failure")
			}
		})
	}
}

/*
=================================================
 2. Retry semantics
=================================================
*/

func TestSupervisor_Retry(t *testing.T) {
	runner := &fakeRunner{
		results: []execution.Result{
			{Completed: false, Err: errors.New("fail")},
			{Completed: false, Err: errors.New("fail")},
			{Completed: true},
		},
	}

	policy := supervisor.DefaultSupervisorPolicy()
	policy.Retry.MaxRetries = 3
	policy.Retry.RetryOnError = true

	var retries atomic.Int32
	hooks := supervisor.Hooks{
		OnRetry: func(context.Context, int) { retries.Add(1) },
	}

	s := supervisor.NewSupervisor(runner, policy, hooks)

	mustFinish(t, time.Second, func() {
		_ = s.Run(
			context.Background(),
			core.Execution{Ctx: context.Background()},
			func(context.Context) error { return nil },
		)
	})

	if runner.calls.Load() != 3 {
		t.Fatalf("expected 3 executions, got %d", runner.calls.Load())
	}

	if retries.Load() != 2 {
		t.Fatalf("expected 2 retries, got %d", retries.Load())
	}
}

/*
=================================================
 3. Restart semantics
=================================================
*/

func TestSupervisor_RestartOnFailure(t *testing.T) {
	runner := &fakeRunner{
		results: []execution.Result{
			{Completed: false, Err: errors.New("fail")},
			{Completed: true},
		},
	}

	policy := supervisor.DefaultSupervisorPolicy()
	policy.Restart = supervisor.RestartOnFailure
	policy.Escalation.EscalateOnRetryExhausted = false // ✅ REQUIRED

	s := supervisor.NewSupervisor(runner, policy, supervisor.Hooks{})

	_ = s.Run(
		context.Background(),
		core.Execution{Ctx: context.Background()},
		func(context.Context) error { return nil },
	)

	if runner.calls.Load() != 2 {
		t.Fatalf("expected 1 restart, got %d calls", runner.calls.Load())
	}
}

/*
=================================================
 4. Escalation semantics
=================================================
*/

func TestSupervisor_EscalationOnPanic(t *testing.T) {
	var giveUp atomic.Int32

	hooks := supervisor.Hooks{
		OnGiveUp: func(_ context.Context, k supervisor.FailureKind) {
			if k != supervisor.FailurePanic {
				t.Fatalf("expected panic escalation, got %v", k)
			}
			giveUp.Add(1)
		},
	}

	runner := &fakeRunner{
		results: []execution.Result{
			{Completed: false, Kind: ierrors.KindPanic},
		},
	}

	policy := supervisor.DefaultSupervisorPolicy()
	policy.Escalation.EscalateOnPanic = true

	s := supervisor.NewSupervisor(runner, policy, hooks)

	mustFinish(t, 500*time.Millisecond, func() {
		_ = s.Run(
			context.Background(),
			core.Execution{Ctx: context.Background()},
			func(context.Context) error { return nil },
		)
	})

	if giveUp.Load() != 1 {
		t.Fatalf("expected escalation exactly once")
	}
}

/*
=================================================
 5. Cancellation safety
=================================================
*/

func TestSupervisor_CancelStopsExecution(t *testing.T) {
	runner := &fakeRunner{
		results: []execution.Result{
			{Completed: false, CancelSource: core.SourceClientCancel},
		},
	}

	policy := supervisor.DefaultSupervisorPolicy()
	policy.Retry.MaxRetries = 10
	policy.Retry.RetryOnError = true

	s := supervisor.NewSupervisor(runner, policy, supervisor.Hooks{})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	mustFinish(t, 500*time.Millisecond, func() {
		_ = s.Run(
			ctx,
			core.Execution{Ctx: ctx},
			func(context.Context) error { return nil },
		)
	})

	if runner.calls.Load() != 1 {
		t.Fatalf("expected single execution on cancel, got %d", runner.calls.Load())
	}
}

/*
=================================================
 6. Hook panic isolation
=================================================
*/

func TestSupervisor_HookPanicsAreIsolated(t *testing.T) {
	hooks := supervisor.Hooks{
		OnStart:   func(context.Context) { panic("boom") },
		OnRetry:   func(context.Context, int) { panic("boom") },
		OnFailure: func(context.Context, supervisor.FailureKind) { panic("boom") },
		OnGiveUp:  func(context.Context, supervisor.FailureKind) { panic("boom") },
	}

	runner := &fakeRunner{
		results: []execution.Result{
			{Completed: false, Err: errors.New("fail")},
		},
	}

	policy := supervisor.DefaultSupervisorPolicy()
	policy.Retry.MaxRetries = 1
	policy.Retry.RetryOnError = true

	s := supervisor.NewSupervisor(runner, policy, hooks)

	mustFinish(t, 500*time.Millisecond, func() {
		_ = s.Run(
			context.Background(),
			core.Execution{Ctx: context.Background()},
			func(context.Context) error { return nil },
		)
	})
}
