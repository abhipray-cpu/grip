package admission_test

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/errors"
)

//
// ---------------------------
// Decision Resolution Tests
// ---------------------------
//

func TestResolveDecision(t *testing.T) {
	tests := []struct {
		name     string
		mode     core.AdmissionMode
		expected admission.Decision
	}{
		{
			name:     "zero value defaults to soft allow",
			mode:     0,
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
			g := core.ExecutionGuarantees{
				AdmissionMode: tt.mode,
			}

			if got := admission.ResolveDecision(g); got != tt.expected {
				t.Fatalf("expected %v, got %v", tt.expected, got)
			}
		})
	}
}

//
// ---------------------------
// Limiter Tests
// ---------------------------
//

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
		t.Fatalf("expected zero-capacity limiter to reject")
	}
}

func TestLimiter_ConcurrentAcquire(t *testing.T) {
	const cap = 5
	const workers = 50

	limiter := admission.NewLimiter(cap)
	var success int32
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if limiter.TryAcquire() {
				atomic.AddInt32(&success, 1)
			}
		}()
	}

	wg.Wait()

	if success != cap {
		t.Fatalf("expected %d successes, got %d", cap, success)
	}
}

//
// ---------------------------
// Controller Admit Tests
// ---------------------------
//

func TestController_Admit(t *testing.T) {
	tests := []struct {
		name          string
		mode          core.AdmissionMode
		capacity      int
		expectErr     error
		expectAcquire bool
	}{
		{
			name:          "zero value defaults to soft allow",
			mode:          0,
			capacity:      10,
			expectErr:     nil,
			expectAcquire: true,
		},
		{
			name:          "soft allow acquires",
			mode:          core.AdmissionSoftAllow,
			capacity:      1,
			expectErr:     nil,
			expectAcquire: true,
		},
		{
			name:          "soft allow proceeds without capacity",
			mode:          core.AdmissionSoftAllow,
			capacity:      0,
			expectErr:     nil,
			expectAcquire: false,
		},
		{
			name:          "soft allow with signal acquires",
			mode:          core.AdmissionSoftAllowWithSignal,
			capacity:      1,
			expectErr:     nil,
			expectAcquire: true,
		},
		{
			name:          "soft allow with signal exhausted",
			mode:          core.AdmissionSoftAllowWithSignal,
			capacity:      0,
			expectErr:     errors.ErrAdmissionSignaled,
			expectAcquire: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := admission.NewController(admission.NewLimiter(tt.capacity))
			exec := core.Execution{
				Guarantees: core.ExecutionGuarantees{
					AdmissionMode: tt.mode,
				},
			}

			acquired, err := ctrl.Admit(exec)

			if err != tt.expectErr {
				t.Fatalf("expected error %v, got %v", tt.expectErr, err)
			}
			if acquired != tt.expectAcquire {
				t.Fatalf("expected acquired=%v, got %v", tt.expectAcquire, acquired)
			}

			ctrl.Done(acquired)
		})
	}
}

//
// ---------------------------
// Error Classification Tests
// ---------------------------
//

func TestAdmissionErrorClassification(t *testing.T) {
	tests := []struct {
		err error
	}{
		{errors.ErrAdmissionRejected},
		{errors.ErrAdmissionSignaled},
	}

	for _, tt := range tests {
		if got := errors.Classify(tt.err); got != errors.KindAdmission {
			t.Fatalf("expected KindAdmission, got %v", got)
		}
	}
}
