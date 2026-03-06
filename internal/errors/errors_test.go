package errors

import (
	stdErrors "errors"
	"fmt"
	"testing"
)

func TestWrap(t *testing.T) {
	base := stdErrors.New("base")

	tests := []struct {
		name string
		in   error
		kind Kind
		want Kind
	}{
		{
			name: "nil input",
			in:   nil,
			kind: KindExecution,
			want: KindUnknown,
		},
		{
			name: "wrap plain error",
			in:   base,
			kind: KindExecution,
			want: KindExecution,
		},
		{
			name: "wrap existing grip error",
			in:   Wrap(KindAdmission, base),
			kind: KindExecution,
			want: KindExecution,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Wrap(tt.kind, tt.in)

			if tt.in == nil {
				if err != nil {
					t.Fatalf("expected nil, got %v", err)
				}
				return
			}

			if got := Classify(err); got != tt.want {
				t.Fatalf("expected kind %v, got %v", tt.want, got)
			}
		})
	}
}

func TestClassify_SentinelErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want Kind
	}{
		{"admission rejected", ErrAdmissionRejected, KindAdmission},
		{"client canceled", ErrClientCanceled, KindCancellation},
		{"deadline exceeded", ErrDeadlineExceeded, KindDeadline},
		{"server shutdown", ErrServerShutdown, KindShutdown},
		{"panic recovered", ErrPanicRecovered, KindPanic},
		{"partial failure", ErrPartialFailure, KindPartial},
		{"insufficient success", ErrInsufficientSuccess, KindPartial},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Classify(tt.err); got != tt.want {
				t.Fatalf("expected %v, got %v", tt.want, got)
			}
		})
	}
}

func TestClassify_WrappedSentinelErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want Kind
	}{
		{
			name: "wrapped admission error",
			err:  fmt.Errorf("wrap: %w", ErrAdmissionRejected),
			want: KindAdmission,
		},
		{
			name: "deeply wrapped deadline error",
			err:  fmt.Errorf("lvl1: %w", fmt.Errorf("lvl2: %w", ErrDeadlineExceeded)),
			want: KindDeadline,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := Classify(tt.err); got != tt.want {
				t.Fatalf("expected %v, got %v", tt.want, got)
			}
		})
	}
}

func TestClassify_GripErrorTakesPrecedence(t *testing.T) {
	base := ErrAdmissionRejected

	err := Wrap(
		KindExecution,
		base,
	)

	if got := Classify(err); got != KindExecution {
		t.Fatalf("expected KindExecution, got %v", got)
	}
}

func TestClassify_DefaultExecution(t *testing.T) {
	err := stdErrors.New("random failure")

	if got := Classify(err); got != KindExecution {
		t.Fatalf("expected KindExecution, got %v", got)
	}
}

func TestErrorsAsAndIsCompatibility(t *testing.T) {
	base := ErrDeadlineExceeded
	err := Wrap(KindExecution, base)

	if !stdErrors.Is(err, base) {
		t.Fatalf("errors.Is failed to match base error")
	}

	var ge *Error
	if !stdErrors.As(err, &ge) {
		t.Fatalf("errors.As failed to extract *Error")
	}
}

func TestErrorStringSafety(t *testing.T) {
	err := &Error{
		Kind: KindExecution,
		Err:  nil,
	}

	_ = err.Error() // must not panic
}
