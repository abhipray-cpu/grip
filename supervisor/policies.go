package supervisor

import (
	"time"

	"github.com/abhipray-cpu/grip/core"
)

// =================================================
//  Failure Classification
// =================================================

// FailureKind is now an alias to core.FailureKind for backward compatibility.
// See core/failure.go for the authoritative definition.
type FailureKind = core.FailureKind

// Backward compatibility constants - mapped to core.FailureKind
const (
	// Successful Execution
	FailureSuccess = core.FailureNone

	// Returned error (non-panic)
	FailureErr = core.FailureHandlerError

	// Panic occurred
	FailurePanic = core.FailurePanic

	// Context cancelled by caller
	FailureCancelled = core.FailureContextCancelled

	// Deadline exceeded (treated as cancellation in core)
	FailureDeadline = core.FailureContextCancelled

	// System shutdown
	FailureShutdown = core.FailureShutdown
)

// =================================================
//  Retry Policy
// =================================================

type RetryPolicy struct {
	// Maximum retry attempts
	// 0 means retries are disabled
	MaxRetries int

	// Whether panic is retryable
	RetryOnPanic bool

	// Whether normal errors are retryable
	RetryOnError bool
}

// =================================================
//  Restart Policy
// =================================================

type RestartPolicy int

const (
	// Never restart a child
	RestartNever RestartPolicy = iota

	// Restart only on failure (error or panic)
	RestartOnFailure

	// Restart even after success
	RestartAlways
)

/*
=================================================
 Escalation Policy
=================================================

Escalation defines BLAST RADIUS.
When escalation triggers:
- siblings are terminated
- failure propagates upward
*/

type EscalationPolicy struct {
	// Escalates immediately on panic
	EscalateOnPanic bool

	// Escalates when retries are exhausted
	EscalateOnRetryExhausted bool

	// Escalates on non-panic errors
	EscalateOnError bool
}

// =================================================
//  Backoff Policy
// =================================================

type BackoffPolicy interface {
	// NextDelay returns delay before next retry attempt.
	NextDelay(attempt int) time.Duration
}

// Exponential backoff
type ExponentialBackoff struct {
	Base time.Duration
	Max  time.Duration
}

func (b ExponentialBackoff) NextDelay(attempt int) time.Duration {
	if attempt <= 0 {
		return b.Base
	}

	d := b.Base << attempt
	if d > b.Max {
		return b.Max
	}
	return d
}

// Supervisor Policy
type SupervisorPolicy struct {
	Retry      RetryPolicy
	Restart    RestartPolicy
	Escalation EscalationPolicy
	Backoff    BackoffPolicy
}

// ShouldRetry decides whether another retry attempt is allowed.
func (p SupervisorPolicy) ShouldRetry(
	kind FailureKind,
	attempt int,
) bool {

	// Retry budget exhausted
	if attempt >= p.Retry.MaxRetries {
		return false
	}

	switch kind {
	case FailurePanic:
		return p.Retry.RetryOnPanic
	case FailureErr:
		return p.Retry.RetryOnError

	default:
		return false
	}
}

// ShouldRestart decides whether child should be restarted.
func (p SupervisorPolicy) ShouldRestart(kind FailureKind) bool {
	switch p.Restart {
	case RestartAlways:
		return true

	case RestartOnFailure:
		return kind == FailureErr || kind == FailurePanic

	default:
		return false
	}
}

// ShouldEscalate decides whether failure should propagate upward.
func (p SupervisorPolicy) ShouldEscalate(
	kind FailureKind,
	retriesExhausted bool,
) bool {

	// Never escalate cancellation or shutdown
	switch kind {
	case FailureCancelled, FailureShutdown:
		return false
	}

	if kind == FailurePanic && p.Escalation.EscalateOnPanic {
		return true
	}

	if retriesExhausted && p.Escalation.EscalateOnRetryExhausted {
		return true
	}

	if kind == FailureErr && p.Escalation.EscalateOnError {
		return true
	}

	return false
}

// Defaults
func DefaultSupervisorPolicy() SupervisorPolicy {
	return SupervisorPolicy{
		Retry: RetryPolicy{
			MaxRetries:   0,
			RetryOnError: false,
			RetryOnPanic: false,
		},
		Restart: RestartOnFailure,
		Escalation: EscalationPolicy{
			EscalateOnPanic:          true,
			EscalateOnRetryExhausted: true,
			EscalateOnError:          false,
		},
		Backoff: ExponentialBackoff{
			Base: 10 * time.Millisecond,
			Max:  1 * time.Second,
		},
	}
}
