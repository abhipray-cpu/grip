package admission

import (
	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/errors"
)

// ============================
// Admission Controller
// ============================

// Controller evaluates whether an execution may proceed.
type Controller struct {
	limiter *Limiter
}

// NewController creates a new admission controller.
func NewController(limiter *Limiter) *Controller {
	return &Controller{
		limiter: limiter,
	}
}

// Admit evaluates admission for a given execution.
//
// Contract:
// - Returns nil → execution proceeds normally
// - Returns ErrAdmissionRejected → execution MUST NOT proceed
// - Returns ErrAdmissionSignaled → execution proceeds, caller must be notified
//
// The boolean return indicates whether capacity was acquired.
func (c *Controller) Admit(exec core.Execution) (acquired bool, err error) {
	decision := ResolveDecision(exec.Guarantees)

	switch decision {

	case DecisionReject:
		return false, errors.ErrAdmissionRejected

	case DecisionAllow:
		if !c.limiter.TryAcquire() {
			// Soft allow MUST proceed even if capacity is exhausted
			return false, nil
		}
		return true, nil

	case DecisionAllowWithSignal:
		if !c.limiter.TryAcquire() {
			// Proceed, but surface signal
			return false, errors.ErrAdmissionSignaled
		}
		return true, nil

	default:
		return false, errors.ErrAdmissionRejected
	}
}

// Done releases capacity ONLY if it was acquired.
func (c *Controller) Done(acquired bool) {
	if acquired {
		c.limiter.Release()
	}
}
