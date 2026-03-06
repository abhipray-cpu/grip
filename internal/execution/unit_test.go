package execution

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
)

// internal/admission/admission_test.go
func TestResolveDecision(t *testing.T) {
	tests := []struct {
		name     string
		mode     core.AdmissionMode
		expected admission.Decision
	}{
		{
			name:     "zero value defaults to soft allow",
			mode:     core.AdmissionMode(0),
			expected: admission.DecisionAllow,
		},
		{
			name:     "hard reject behaves as soft allow (zero-value)",
			mode:     core.AdmissionHardReject,
			expected: admission.DecisionAllow,
		},
		{
			name:     "soft allow",
			mode:     core.AdmissionSoftAllow,
			expected: admission.DecisionAllow,
		},
		{
			name:     "soft allow with signal",
			mode:     core.AdmissionSoftAllowWithSignal,
			expected: admission.DecisionAllowWithSignal,
		},
		{
			name:     "unknown non-zero defaults to reject",
			mode:     core.AdmissionMode(999),
			expected: admission.DecisionReject,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := core.ExecutionGuarantees{AdmissionMode: tt.mode}
			if got := admission.ResolveDecision(g); got != tt.expected {
				t.Fatalf("expected %v, got %v", tt.expected, got)
			}
		})
	}
}

func TestLimiter_BasicAcquireRelease(t *testing.T) {
	limiter := admission.NewLimiter(1)

	if !limiter.TryAcquire() {
		t.Fatalf("expected first acquire to succeed")
	}

	if limiter.TryAcquire() {
		t.Fatalf("expected second acquire to fail")
	}

	limiter.Release()

	if !limiter.TryAcquire() {
		t.Fatalf("expected acquire after release to succeed")
	}
}

func TestLimiter_ZeroCapacity(t *testing.T) {
	limiter := admission.NewLimiter(0)

	if limiter.TryAcquire() {
		t.Fatalf("expected acquire to fail when capacity is zero")
	}
}

func TestLimiter_ConcurrentAcquire(t *testing.T) {
	const capacity = 5
	const goroutines = 100

	limiter := admission.NewLimiter(capacity)

	var success int32
	var wg sync.WaitGroup

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if limiter.TryAcquire() {
				atomic.AddInt32(&success, 1)
			}
		}()
	}

	wg.Wait()

	if success != capacity {
		t.Fatalf("expected %d acquires, got %d", capacity, success)
	}
}

func TestLimiter_ReleaseWithoutAcquire(t *testing.T) {
	limiter := admission.NewLimiter(1)

	// Should not panic or corrupt state
	limiter.Release()

	if !limiter.TryAcquire() {
		t.Fatalf("expected acquire to succeed after safe release")
	}
}

func TestApplyDeadlinePolicy(t *testing.T) {
	baseCtx := context.Background()
	withDeadline, cancel := context.WithDeadline(baseCtx, time.Now().Add(time.Minute))
	defer cancel()

	tests := []struct {
		name           string
		ctx            context.Context
		policy         core.DeadlinePolicy
		expectDeadline bool
		expectPost     bool
	}{
		{
			name:           "before admission keeps deadline",
			ctx:            withDeadline,
			policy:         core.DeadlineBeforeAdmission,
			expectDeadline: true,
			expectPost:     false,
		},
		{
			name:           "after admission strips then reapplies",
			ctx:            withDeadline,
			policy:         core.DeadlineAfterAdmission,
			expectDeadline: false,
			expectPost:     true,
		},
		{
			name:           "ignore after admission strips permanently",
			ctx:            withDeadline,
			policy:         core.DeadlineIgnoreAfterAdmission,
			expectDeadline: false,
			expectPost:     false,
		},
		{
			name:           "no deadline present",
			ctx:            baseCtx,
			policy:         core.DeadlineAfterAdmission,
			expectDeadline: false,
			expectPost:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			admissionCtx, post := ApplyDeadlinePolicy(tt.ctx, tt.policy)

			_, hasDeadline := admissionCtx.Deadline()
			if hasDeadline != tt.expectDeadline {
				t.Fatalf("deadline presence mismatch")
			}

			if tt.expectPost && post.IsZero() {
				t.Fatalf("expected post-admission deadline")
			}

			if !tt.expectPost && !post.IsZero() {
				t.Fatalf("unexpected post-admission deadline")
			}
		})
	}
}
func TestCancellationSource_ClientCancel(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	shutdown := make(chan struct{})

	ctx, _ := core.DeriveExecutionContext(parent, shutdown, time.Time{})
	cancel()

	<-ctx.Done()

	if src := core.CancellationSourceOf(ctx); src != core.SourceClientCancel {
		t.Fatalf("expected client cancel, got %v", src)
	}
}

func TestErrorClassification(t *testing.T) {
	tests := []struct {
		err      error
		expected ierrors.Kind
	}{
		{ierrors.ErrAdmissionRejected, ierrors.KindAdmission},
		{fmt.Errorf("wrapped: %w", ierrors.ErrAdmissionRejected), ierrors.KindAdmission},
		{nil, ierrors.KindUnknown},
	}

	for _, tt := range tests {
		if got := ierrors.Classify(tt.err); got != tt.expected {
			t.Fatalf("expected %v, got %v", tt.expected, got)
		}
	}
}

func TestBuildResult_ContextCancelPrecedence(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	res := BuildResult(ctx, errors.New("exec error"))

	if res.Err == nil || res.Completed {
		t.Fatalf("expected cancellation to win")
	}
}
