// Package admission provides public access to admission control primitives.
//
// This package re-exports types from the internal admission implementation,
// making them available for external consumers who need to customize
// admission behavior beyond the defaults provided by unary.New() or
// serverstream.New().
//
// Most users will not need this package directly — the WithAdmissionLimit(n)
// option function on each RPC package is the preferred way to set capacity.
// This package is for advanced use cases that need direct limiter access.
package admission

import "github.com/abhipray-cpu/grip/internal/admission"

// Limiter enforces concurrent execution capacity.
//
// Semantics:
//
//	capacity > 0  → bounded capacity
//	capacity == 0 → no capacity (reject all)
//	capacity < 0  → unlimited capacity
type Limiter = admission.Limiter

// NewLimiter creates a new admission limiter with the given capacity.
//
//	admission.NewLimiter(100)  → max 100 concurrent
//	admission.NewLimiter(-1)  → unlimited
//	admission.NewLimiter(0)   → reject all
func NewLimiter(capacity int) *Limiter {
	return admission.NewLimiter(capacity)
}

// Controller evaluates whether an execution may proceed
// based on the configured limiter and admission mode.
type Controller = admission.Controller

// NewController creates a new admission controller.
func NewController(limiter *Limiter) *Controller {
	return admission.NewController(limiter)
}

// Decision represents the outcome of admission evaluation.
type Decision = admission.Decision

const (
	// DecisionAllow means execution is fully admitted.
	DecisionAllow = admission.DecisionAllow

	// DecisionReject means execution MUST NOT proceed.
	DecisionReject = admission.DecisionReject

	// DecisionAllowWithSignal means execution proceeds
	// but admission failure must be surfaced to the caller.
	DecisionAllowWithSignal = admission.DecisionAllowWithSignal
)

// ResolveDecision maps ExecutionGuarantees into an admission decision.
var ResolveDecision = admission.ResolveDecision

// Error sentinels for admission outcomes.
var (
	// ErrAdmissionRejected indicates execution was not admitted.
	ErrAdmissionRejected = admission.ErrAdmissionRejected

	// ErrAdmissionSignaled indicates execution was admitted
	// but with an explicit failure signal.
	ErrAdmissionSignaled = admission.ErrAdmissionSignaled
)

// IsRejected returns true if the error represents a hard admission rejection.
var IsRejected = admission.IsRejected

// IsSignaled returns true if the error represents a soft admission signal.
var IsSignaled = admission.IsSignaled
