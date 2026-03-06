package errors

import (
	"errors"
	"fmt"
)

// ============================
// Canonical Sentinel Errors
// ============================

// Admission & Capacity
var (
	ErrAdmissionRejected = errors.New("admission rejected")
	ErrAdmissionSignaled = errors.New("admission capacity exceeded (signaled)")
	ErrQueueFull         = errors.New("queue full")
)

// Cancellation & Shutdown
var (
	ErrClientCanceled   = errors.New("client canceled")
	ErrServerShutdown   = errors.New("server shutdown")
	ErrDeadlineExceeded = errors.New("deadline exceeded")
)

// Execution Failures
var (
	ErrExecutionFailed = errors.New("execution failed")
	ErrPanicRecovered  = errors.New("panic recovered")
)

// Stream / Message Semantics
var (
	ErrPartialFailure      = errors.New("partial failure")
	ErrInsufficientSuccess = errors.New("insufficient success")
)

// ============================
// Internal Error Wrapper
// ============================

// Error wraps an underlying error with semantic intent.
type Error struct {
	Kind Kind
	Err  error
}

func (e *Error) Error() string {
	if e.Err == nil {
		return fmt.Sprintf("%d", e.Kind)
	}
	return fmt.Sprintf("%d", e.Kind) + ": " + e.Err.Error()
}

func (e *Error) Unwrap() error {
	return e.Err
}
