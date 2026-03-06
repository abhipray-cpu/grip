package core

import "errors"

// ============================
// Unified Failure Classification
// ============================
// This file consolidates failure classification logic from:
// - supervisor/policies.go (FailureKind enum)
// - internal/stream/failure.go (FailureKind enum)
// - clientstream/failure.go (FailureKind enum)
//
// Single source of truth for failure semantics across all RPC types.

type FailureKind int

const (
	// No failures (successful processing)
	FailureNone FailureKind = iota

	// User handler returned an error
	FailureHandlerError

	// Context cancelled (client cancel, deadline)
	FailureContextCancelled

	// Backpressure rejected the message
	FailureBackpressure

	// Ordering system closed or violated
	FailureOrdering

	// Stream is shutting down
	FailureShutdown

	// Internal invariant violated (BUG)
	// This is NEVER retryable and ALWAYS terminal
	FailureInternal

	// Admission rejected
	FailureAdmission

	// Panic recovered
	FailurePanic
)

// String returns a human-readable name for the failure kind
func (fk FailureKind) String() string {
	switch fk {
	case FailureNone:
		return "none"
	case FailureHandlerError:
		return "handler_error"
	case FailureContextCancelled:
		return "context_cancelled"
	case FailureBackpressure:
		return "backpressure"
	case FailureOrdering:
		return "ordering"
	case FailureShutdown:
		return "shutdown"
	case FailureInternal:
		return "internal"
	case FailureAdmission:
		return "admission"
	case FailurePanic:
		return "panic"
	default:
		return "unknown"
	}
}

// ============================
// Classification Helpers
// ============================

// IsFailure reports whether kind represents a failure.
func IsFailure(kind FailureKind) bool {
	return kind != FailureNone
}

// IsRetryable reports whether the execution MAY be retried
// without violating correctness.
func IsRetryable(kind FailureKind) bool {
	switch kind {
	case FailureHandlerError, FailureBackpressure:
		return true

	case FailureContextCancelled,
		FailureShutdown,
		FailureOrdering,
		FailureInternal,
		FailureAdmission,
		FailurePanic:
		return false

	default:
		return false
	}
}

// IsTerminal reports whether the failure MUST terminate
// the execution or stream immediately.
func IsTerminal(kind FailureKind) bool {
	switch kind {
	case FailureShutdown, FailureOrdering, FailureInternal, FailurePanic:
		return true

	default:
		return false
	}
}

// BreakOrdering reports whether ordering guarantees are invalidated
// by this failure (execution cannot safely retry after this).
func BreakOrdering(kind FailureKind) bool {
	switch kind {
	case FailureOrdering, FailureInternal:
		return true

	default:
		return false
	}
}

// ============================
// Standard Errors
// ============================

var (
	// ErrStreamClosed is returned when stream is no longer accepting messages
	ErrStreamClosed = errors.New("stream: closed")

	// ErrBackpressure is returned when backpressure rejects the message
	ErrBackpressure = errors.New("stream: backpressure rejection")

	// ErrPanicRecovered is returned when a panic was caught
	ErrPanicRecovered = errors.New("stream: panic recovered")

	// ErrOrderingClosed is returned when ordering system is closed
	ErrOrderingClosed = errors.New("stream: ordering closed")

	// ErrAdmissionRejected is returned when admission rejects execution
	ErrAdmissionRejected = errors.New("admission: rejected")

	// ErrAdmissionSignaled is returned when admission signals degradation
	ErrAdmissionSignaled = errors.New("admission: signaled")

	// ErrServerShutdown is returned when server is shutting down
	ErrServerShutdown = errors.New("server: shutdown")

	// ErrClientCanceled is returned when client cancelled
	ErrClientCanceled = errors.New("client: canceled")

	// ErrDeadlineExceeded is returned when deadline exceeded
	ErrDeadlineExceeded = errors.New("deadline: exceeded")

	// ErrPartialFailure is returned when partial batch failed
	ErrPartialFailure = errors.New("execution: partial failure")

	// ErrInsufficientSuccess is returned when insufficient items succeeded
	ErrInsufficientSuccess = errors.New("execution: insufficient success")
)

// ============================
// Classify from Error
// ============================

// Classify maps an error to a FailureKind.
// This is the canonical way to classify errors across all packages.
func Classify(err error) FailureKind {
	if err == nil {
		return FailureNone
	}

	// Check standard errors first
	switch {
	case errors.Is(err, ErrAdmissionRejected), errors.Is(err, ErrAdmissionSignaled):
		return FailureAdmission

	case errors.Is(err, ErrClientCanceled):
		return FailureContextCancelled

	case errors.Is(err, ErrDeadlineExceeded):
		return FailureContextCancelled

	case errors.Is(err, ErrServerShutdown):
		return FailureShutdown

	case errors.Is(err, ErrPanicRecovered):
		return FailurePanic

	case errors.Is(err, ErrBackpressure):
		return FailureBackpressure

	case errors.Is(err, ErrOrderingClosed):
		return FailureOrdering

	case errors.Is(err, ErrStreamClosed):
		return FailureShutdown
	}

	// Default to handler error (most common)
	return FailureHandlerError
}
