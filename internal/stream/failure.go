package stream

import "github.com/abhipray-cpu/grip/core"

// FailureKind is an alias to core.FailureKind.
// See core/failure.go for the authoritative definition.
type FailureKind = core.FailureKind

// Backward compatibility constants - mapped to core.FailureKind
const (
	// No failures (successful processing)
	FailureNone = core.FailureNone

	// User handler returned an error
	FailureHandlerError = core.FailureHandlerError

	// Context cancelled (client cancel, deadline)
	FailureContextCancelled = core.FailureContextCancelled

	// Backpressure rejected the message
	FailureBackpressure = core.FailureBackpressure

	// Ordering system closed or violated
	FailureOrdering = core.FailureOrdering

	// Stream is shutting down
	FailureShutdown = core.FailureShutdown

	// Internal invariant violated (BUG)
	// This is NEVER retryable and ALWAYS terminal
	FailureInternal = core.FailureInternal
)

// Optional error helpers - kept for backward compatibility
var (
	// Returned when stream is no longer accepting message
	ErrStreamClosed = core.ErrStreamClosed

	// Returned when ordering is closed or violated
	ErrBackpressure = core.ErrBackpressure

	// Panic recovered
	ErrPanicRecovered = core.ErrPanicRecovered
)

// IsFailure reports whether kind represents a failure.
// Delegates to core.IsFailure.
func IsFailure(kind FailureKind) bool {
	return core.IsFailure(kind)
}

// IsRetryable reports whether the message MAY be retried
// without violating correctness.
// Delegates to core.IsRetryable.
func IsRetryable(kind FailureKind) bool {
	return core.IsRetryable(kind)
}

// IsTermainl reportes whether the FAILURE
// must terminate the stream.
// Delegates to core.IsTerminal.
func IsTerminal(kind FailureKind) bool {
	return core.IsTerminal(kind)
}

// BreakOrdering reports whether this failure
// invalidates ordering guarantees.
// Delegates to core.BreakOrdering.
func BreakOrdering(kind FailureKind) bool {
	return core.BreakOrdering(kind)
}

// FailureFromError maps known erros to FailureKind.
func FailurFromError(err error) FailureKind {
	if err == nil {
		return FailureNone
	}

	switch err {
	case ErrStreamClosed:
		return FailureShutdown
	case ErrOrderingClosed:
		return FailureOrdering
	case ErrBackpressure:
		return FailureBackpressure
	default:
		return FailureHandlerError
	}
}
