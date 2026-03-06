package admission

import "github.com/abhipray-cpu/grip/core"

// ============================
// Admission Decision
// ============================

// Decision represents the outcome of admission evaluation.
type Decision int

const (
	// DecisionAllow means execution is fully admitted.
	DecisionAllow Decision = iota

	// DecisionReject means execution MUST NOT proceed
	DecisionReject

	// DecisionAllowWithSignal means execution proceeds
	// but admission failure must be surfaced to caller.
	DecisionAllowWithSignal
)

// ============================
// Decision Resolution
// ============================

// ResolveDecision maps ExecutionGuarantees into an admission decision.
func ResolveDecision(g core.ExecutionGuarantees) Decision {
	if g.AdmissionMode == 0 {
		return DecisionAllow
	}

	switch g.AdmissionMode {
	case core.AdmissionHardReject:
		return DecisionReject
	case core.AdmissionSoftAllow:
		return DecisionAllow
	case core.AdmissionSoftAllowWithSignal:
		return DecisionAllowWithSignal
	default:
		// Defensive default - safest behavior
		return DecisionReject
	}
}
