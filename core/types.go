package core

// ============================
// Admission & Backpressure
// ============================

// AdmissionMode defines what happens when execution capacity is exhausted.
type AdmissionMode int

const (
	// AdmissionHardReject rejects requests immediately when capacity is full.
	AdmissionHardReject AdmissionMode = iota

	// AdmissionSoftAllow allows execution on best-effort basis.
	AdmissionSoftAllow

	// AdmissionSoftAllowWithSignal allows execution but surfaces an explicit
	// admission failure signal to the caller.
	AdmissionSoftAllowWithSignal
)

// ============================
// Deadline Semantics
// ============================

// DeadlinePolicy defines when deadlines are enforced.
type DeadlinePolicy int

const (
	// DeadlineBeforeAdmission counts queueing time toward deadlines.
	DeadlineBeforeAdmission DeadlinePolicy = iota

	// DeadlineAfterAdmission enforces deadlines only after execution begins.
	DeadlineAfterAdmission

	// DeadlineIgnoreAfterAdmission ignores the deadlines once admitted.
	DeadlineIgnoreAfterAdmission
)

// ============================
// Unified Execution Guarantees
// ============================

// ExecutionGuarantees defines the complete behavioral contract for an execution.
//
// Only fields that are actively enforced by the execution pipeline are included.
// AdmissionMode controls capacity gating. DeadlinePolicy controls deadline enforcement.
type ExecutionGuarantees struct {
	AdmissionMode  AdmissionMode
	DeadlinePolicy DeadlinePolicy
}
