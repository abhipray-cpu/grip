package clientstream

import (
	"context"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 Failure Model — Client Stream
===========================================================

FailureKind classifies execution outcomes.

This is a PURE classification layer.
No side effects.
No retries.
No execution.
*/

// FailureKind is an alias to core.FailureKind.
// See core/failure.go for the authoritative definition.
type FailureKind = core.FailureKind

// Backward compatibility constants - mapped to core.FailureKind
const (
	FailureNone = core.FailureNone

	FailureHandlerError     = core.FailureHandlerError
	FailureContextCancelled = core.FailureContextCancelled
	FailureBackpressure     = core.FailureBackpressure
	FailureOrdering         = core.FailureOrdering
	FailureShutdown         = core.FailureShutdown
	FailureInternal         = core.FailureInternal
)

// ClassifyFailure maps execution error → FailureKind
// Handles context errors and delegates to core.Classify for others.
func ClassifyFailure(err error) FailureKind {
	if err == nil {
		return FailureNone
	}

	// Handle context errors directly
	switch err {
	case context.Canceled, context.DeadlineExceeded:
		return FailureContextCancelled
	}

	// For known stream errors, use stream package helpers
	if err == stream.ErrOrderingClosed {
		return FailureOrdering
	}
	if err == stream.ErrBackpressure {
		return FailureBackpressure
	}

	// Delegate to core.Classify for other errors
	return core.Classify(err)
}

// IsRetryable reports whether a failure MAY be retried
// Delegates to core.IsRetryable.
func IsRetryable(kind FailureKind) bool {
	return core.IsRetryable(kind)
}

// IsTerminal reports whether failure must terminate stream
// Delegates to core.IsTerminal.
func IsTerminal(kind FailureKind) bool {
	return core.IsTerminal(kind)
}

// BreakOrdering reports whether ordering guarantees are invalidated
// Delegates to core.BreakOrdering.
func BreakOrdering(kind FailureKind) bool {
	return core.BreakOrdering(kind)
}
