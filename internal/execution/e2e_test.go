package execution

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
)

/*
-------------------------------------------------
 Admission × Execution Semantics
-------------------------------------------------
*/

func TestExecutor_AdmissionSemantics(t *testing.T) {
	tests := []struct {
		name       string
		mode       core.AdmissionMode
		capacity   int
		expectRun  bool
		expectKind ierrors.Kind
		expectErr  bool
	}{
		{
			name:      "zero value defaults to soft allow",
			mode:      0,
			capacity:  10,
			expectRun: true,
			expectErr: false,
		},
		{
			name:      "soft allow executes even when full",
			mode:      core.AdmissionSoftAllow,
			capacity:  0,
			expectRun: true, // FIXED
			expectErr: false,
		},
		{
			name:       "soft allow with signal executes and signals",
			mode:       core.AdmissionSoftAllowWithSignal,
			capacity:   0,
			expectRun:  true,
			expectKind: ierrors.KindAdmission,
			expectErr:  true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := admission.NewController(admission.NewLimiter(tt.capacity))
			exec := NewExecutor(ctrl, newTestShutdown())

			var ran atomic.Bool

			res := exec.Execute(core.Execution{
				Ctx: context.Background(),
				Guarantees: core.ExecutionGuarantees{
					AdmissionMode: tt.mode,
				},
			}, func(ctx context.Context) error {
				ran.Store(true)
				return nil
			})

			if ran.Load() != tt.expectRun {
				t.Fatalf("expected run=%v got=%v", tt.expectRun, ran.Load())
			}

			if tt.expectErr && res.Err == nil {
				t.Fatalf("expected error")
			}

			if !tt.expectErr && res.Err != nil {
				t.Fatalf("unexpected error: %v", res.Err)
			}

			if tt.expectErr && res.Kind != tt.expectKind {
				t.Fatalf("expected kind=%v got=%v", tt.expectKind, res.Kind)
			}
		})
	}
}

/*
-------------------------------------------------
 Deadline Policy Semantics
-------------------------------------------------
*/

func TestExecutor_DeadlinePolicies(t *testing.T) {
	tests := []struct {
		name       string
		policy     core.DeadlinePolicy
		sleep      time.Duration
		expectDone bool
		expectSrc  core.CancellationSource
	}{
		{
			name:       "deadline before admission cancels execution",
			policy:     core.DeadlineBeforeAdmission,
			sleep:      500 * time.Millisecond,
			expectDone: false,
			expectSrc:  core.SourceDeadlineExceeded,
		},
		{
			name:       "deadline ignored after admission",
			policy:     core.DeadlineIgnoreAfterAdmission,
			sleep:      10 * time.Millisecond,
			expectDone: true,
		},
		{
			name:       "deadline enforced after admission",
			policy:     core.DeadlineAfterAdmission,
			sleep:      500 * time.Millisecond,
			expectDone: false,
			expectSrc:  core.SourceDeadlineExceeded,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {

			// 🔥 DEADLINE MUST EXPIRE DURING EXECUTION
			ctx, cancel := context.WithDeadline(
				context.Background(),
				time.Now().Add(100*time.Millisecond),
			)
			defer cancel()

			ctrl := admission.NewController(admission.NewLimiter(1))
			exec := NewExecutor(ctrl, newTestShutdown())

			res := exec.Execute(core.Execution{
				Ctx: ctx,
				Guarantees: core.ExecutionGuarantees{
					AdmissionMode:  core.AdmissionSoftAllow,
					DeadlinePolicy: tt.policy,
				},
			}, func(ctx context.Context) error {
				time.Sleep(tt.sleep)
				return nil
			})

			if res.Completed != tt.expectDone {
				t.Fatalf("expected completed=%v got=%v", tt.expectDone, res.Completed)
			}

			if !tt.expectDone && res.CancelSource != tt.expectSrc {
				t.Fatalf("expected cancel source %v got %v", tt.expectSrc, res.CancelSource)
			}
		})
	}
}

/*
-------------------------------------------------
 Cancellation Precedence (Deterministic Only)
-------------------------------------------------
*/

func TestExecutor_CancellationPrecedence(t *testing.T) {
	tests := []struct {
		name     string
		trigger  func(cancel context.CancelFunc, shutdown chan struct{})
		expected core.CancellationSource
	}{
		{
			name: "client cancel",
			trigger: func(cancel context.CancelFunc, _ chan struct{}) {
				cancel()
			},
			expected: core.SourceClientCancel,
		},
		{
			name: "server shutdown wins",
			trigger: func(_ context.CancelFunc, shutdown chan struct{}) {
				close(shutdown)
			},
			expected: core.SourceServerShutdown,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parent, cancel := context.WithCancel(context.Background())
			shutdown := make(chan struct{})

			ctrl := admission.NewController(admission.NewLimiter(1))
			exec := NewExecutor(ctrl, shutdownController(shutdown))

			go tt.trigger(cancel, shutdown)

			res := exec.Execute(core.Execution{
				Ctx: parent,
				Guarantees: core.ExecutionGuarantees{
					AdmissionMode: core.AdmissionSoftAllow,
				},
			}, func(ctx context.Context) error {
				<-ctx.Done()
				return ctx.Err()
			})

			if res.CancelSource != tt.expected {
				t.Fatalf("expected %v got %v", tt.expected, res.CancelSource)
			}
		})
	}
}

/*
-------------------------------------------------
 Admission Signal Precedence
-------------------------------------------------
*/

func TestExecutor_AdmissionSignalPrecedence(t *testing.T) {
	tests := []struct {
		name       string
		fn         func(ctx context.Context) error
		expectKind ierrors.Kind
	}{
		{"signal beats success", func(ctx context.Context) error { return nil }, ierrors.KindAdmission},
		{"signal beats error", func(ctx context.Context) error { return errors.New("boom") }, ierrors.KindAdmission},
		{"signal beats panic", func(ctx context.Context) error { panic("boom") }, ierrors.KindAdmission},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := admission.NewController(admission.NewLimiter(0))
			exec := NewExecutor(ctrl, newTestShutdown())

			res := exec.Execute(core.Execution{
				Ctx: context.Background(),
				Guarantees: core.ExecutionGuarantees{
					AdmissionMode: core.AdmissionSoftAllowWithSignal,
				},
			}, tt.fn)

			if res.Kind != tt.expectKind {
				t.Fatalf("expected %v got %v", tt.expectKind, res.Kind)
			}
		})
	}
}

/*
-------------------------------------------------
 Panic Safety
-------------------------------------------------
*/

func TestExecutor_PanicSafety(t *testing.T) {
	tests := []struct {
		name  string
		panic any
	}{
		{"panic string", "boom"},
		{"panic error", errors.New("boom")},
		{"panic nil", nil},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := admission.NewController(admission.NewLimiter(1))
			exec := NewExecutor(ctrl, newTestShutdown())

			res := exec.Execute(core.Execution{
				Ctx: context.Background(),
				Guarantees: core.ExecutionGuarantees{
					AdmissionMode: core.AdmissionSoftAllow,
				},
			}, func(ctx context.Context) error {
				panic(tt.panic)
			})

			if res.Kind != ierrors.KindPanic {
				t.Fatalf("expected panic kind got %v", res.Kind)
			}
		})
	}
}

/*
-------------------------------------------------
 Test Helpers
-------------------------------------------------
*/

type testShutdown struct {
	ch   chan struct{}
	once sync.Once
}

func newTestShutdown() *testShutdown {
	return &testShutdown{ch: make(chan struct{})}
}

func (s *testShutdown) BeginShutdown() {
	s.once.Do(func() {
		close(s.ch)
	})
}

func (s *testShutdown) Done() <-chan struct{} {
	return s.ch
}

func shutdownController(ch chan struct{}) core.ShutdownCoordinator {
	return &testShutdown{ch: ch}
}
