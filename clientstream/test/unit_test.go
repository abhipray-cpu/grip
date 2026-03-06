package clientstream_test

import (
	"context"
	"errors"
	"testing"

	"github.com/abhipray-cpu/grip/backpressure"
	clientstream "github.com/abhipray-cpu/grip/clientstream"
	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 Test Fakes
===========================================================
*/

// ----------------------------
// Fake Ordering Resolver
// ----------------------------

type fakeOrdering struct {
	allow bool
}

var _ clientstream.OrderingResolver = (*fakeOrdering)(nil)

func (f *fakeOrdering) Wait(
	ctx context.Context,
	key string,
) (stream.ReleaseFunc, error) {

	if !f.allow {
		return nil, stream.ErrOrderingClosed
	}

	return func() {}, nil
}

func (f *fakeOrdering) Close() {}

// ----------------------------
// Fake Shutdown Coordinator
// ----------------------------

type fakeShutdown struct {
	ch chan struct{}
}

var _ core.ShutdownCoordinator = (*fakeShutdown)(nil)

func newFakeShutdown(closed bool) *fakeShutdown {
	ch := make(chan struct{})
	if closed {
		close(ch)
	}
	return &fakeShutdown{ch: ch}
}

func (f *fakeShutdown) Done() <-chan struct{} {
	return f.ch
}

func (f *fakeShutdown) BeginShutdown() {
	select {
	case <-f.ch:
		// already closed
	default:
		close(f.ch)
	}
}

/*
===========================================================
 UNIT TESTS — Gate Admission
===========================================================
*/

func TestGate_AdmissionMatrix(t *testing.T) {
	tests := []struct {
		name string

		orderingAllows     bool
		backpressureAllows bool
		shutdown           bool
		cancelCtx          bool

		expectError bool
	}{
		{
			name:               "happy path",
			orderingAllows:     true,
			backpressureAllows: true,
		},
		{
			name:           "ordering rejects",
			orderingAllows: false,
			expectError:    true,
		},
		{
			name:               "backpressure rejects",
			orderingAllows:     true,
			backpressureAllows: false,
			expectError:        true,
		},
		{
			name:        "shutdown before admit",
			shutdown:    true,
			expectError: true,
		},
		{
			name:        "context cancelled",
			cancelCtx:   true,
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			if tt.cancelCtx {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			ordering := &fakeOrdering{allow: tt.orderingAllows}

			limiterCap := 0
			if tt.backpressureAllows {
				limiterCap = 1
			}

			bp := backpressure.NewController(
				backpressure.PolicyHardReject,
				backpressure.NewQueue(),
				backpressure.NewLimiter(limiterCap),
			)

			shutdown := newFakeShutdown(tt.shutdown)

			gate := clientstream.NewGate(
				ordering,
				bp,
				shutdown,
			)

			release, err := gate.Admit(ctx, "key")

			if tt.expectError {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if release != nil {
					t.Fatalf("expected nil release func on error")
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if release == nil {
				t.Fatalf("expected release func, got nil")
			}

			release()
		})
	}
}

/*
===========================================================
 UNIT TESTS — Failure Classification
===========================================================
*/

func TestFailure_ClassificationMatrix(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want clientstream.FailureKind
	}{
		{"nil error", nil, clientstream.FailureNone},
		{"context canceled", context.Canceled, clientstream.FailureContextCancelled},
		{"deadline exceeded", context.DeadlineExceeded, clientstream.FailureContextCancelled},
		{"ordering closed", stream.ErrOrderingClosed, clientstream.FailureOrdering},
		{"backpressure rejection", stream.ErrBackpressure, clientstream.FailureBackpressure},
		{"handler error", errors.New("boom"), clientstream.FailureHandlerError},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := clientstream.ClassifyFailure(tt.err)
			if got != tt.want {
				t.Fatalf(
					"ClassifyFailure(%v) = %v, want %v",
					tt.err, got, tt.want,
				)
			}
		})
	}
}

/*
===========================================================
 UNIT TESTS — Retryability
===========================================================
*/

func TestFailure_RetryabilityMatrix(t *testing.T) {
	tests := []struct {
		name      string
		kind      clientstream.FailureKind
		retryable bool
	}{
		{"handler error", clientstream.FailureHandlerError, true},
		{"backpressure", clientstream.FailureBackpressure, true},
		{"context canceled", clientstream.FailureContextCancelled, false},
		{"shutdown", clientstream.FailureShutdown, false},
		{"ordering failure", clientstream.FailureOrdering, false},
		{"internal", clientstream.FailureInternal, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := clientstream.IsRetryable(tt.kind)
			if got != tt.retryable {
				t.Fatalf(
					"IsRetryable(%v) = %v, want %v",
					tt.kind, got, tt.retryable,
				)
			}
		})
	}
}

/*
===========================================================
 UNIT TESTS — Terminal Failures
===========================================================
*/

func TestFailure_TerminalityMatrix(t *testing.T) {
	tests := []struct {
		name     string
		kind     clientstream.FailureKind
		terminal bool
	}{
		{"handler error", clientstream.FailureHandlerError, false},
		{"backpressure", clientstream.FailureBackpressure, false},
		{"shutdown", clientstream.FailureShutdown, true},
		{"ordering failure", clientstream.FailureOrdering, true},
		{"internal", clientstream.FailureInternal, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := clientstream.IsTerminal(tt.kind)
			if got != tt.terminal {
				t.Fatalf(
					"IsTerminal(%v) = %v, want %v",
					tt.kind, got, tt.terminal,
				)
			}
		})
	}
}

/*
===========================================================
 UNIT TESTS — Ordering Break
===========================================================
*/

func TestFailure_BreakOrderingMatrix(t *testing.T) {
	tests := []struct {
		name   string
		kind   clientstream.FailureKind
		breaks bool
	}{
		{"handler error", clientstream.FailureHandlerError, false},
		{"backpressure", clientstream.FailureBackpressure, false},
		{"ordering failure", clientstream.FailureOrdering, true},
		{"internal", clientstream.FailureInternal, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := clientstream.BreakOrdering(tt.kind)
			if got != tt.breaks {
				t.Fatalf(
					"BreakOrdering(%v) = %v, want %v",
					tt.kind, got, tt.breaks,
				)
			}
		})
	}
}

/*
===========================================================
 UNIT TESTS — Options Safety
===========================================================
*/

func TestOptions_ConstructionMatrix(t *testing.T) {
	tests := []struct {
		name            string
		nilOrdering     bool
		nilBackpressure bool
		nilShutdown     bool
		expectPanic     bool
	}{
		{"all valid", false, false, false, false},
		{"nil ordering", true, false, false, true},
		{"nil backpressure", false, true, false, true},
		{"nil shutdown", false, false, true, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				r := recover()
				if tt.expectPanic && r == nil {
					t.Fatalf("expected panic, got none")
				}
				if !tt.expectPanic && r != nil {
					t.Fatalf("unexpected panic: %v", r)
				}
			}()

			var ordering clientstream.OrderingResolver
			var bp *backpressure.Controller
			var shutdown core.ShutdownCoordinator

			if !tt.nilOrdering {
				ordering = &fakeOrdering{}
			}
			if !tt.nilBackpressure {
				bp = backpressure.NewController(
					backpressure.PolicyHardReject,
					backpressure.NewQueue(),
					backpressure.NewLimiter(1),
				)
			}
			if !tt.nilShutdown {
				shutdown = &fakeShutdown{}
			}

			_ = clientstream.NewGate(
				ordering,
				bp,
				shutdown,
			)
		})
	}
}
