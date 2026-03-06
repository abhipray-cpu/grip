package stream

import (
	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/execution"
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

/*
===========================================================
 Pipeline Factory — Unified Composition
===========================================================

Pipeline factory consolidates the standard pattern:
  1. Create admission controller from limiter
  2. Create executor wrapping admission + shutdown
  3. Create supervisor wrapping executor + hooks

This pattern is used by Unary, ServerStream, and others.

Factory ensures:
- Consistent initialization order
- Proper dependency injection
- Single place to modify pipeline
- Reduced code duplication
*/

// PipelineConfig holds configuration for pipeline creation.
type PipelineConfig struct {
	AdmissionLimiter *admission.Limiter
	SupervisorPolicy supervisor.SupervisorPolicy
	Shutdown         core.ShutdownCoordinator
	SupervisorHooks  supervisor.Hooks
	MetricsSink      metrics.Sink
}

// Pipeline represents the complete admission → execution → supervision pipeline.
type Pipeline struct {
	Admission  *admission.Controller
	Executor   *execution.Executor
	Supervisor *supervisor.Supervisor
}

// NewPipeline creates a complete pipeline from configuration.
//
// The pipeline follows this initialization order:
//  1. Admission Controller (controls capacity)
//  2. Executor (wraps admission + shutdown)
//  3. Supervisor (wraps executor + hooks)
//
// This ensures proper layering and single responsibility.
func NewPipeline(cfg *PipelineConfig) *Pipeline {
	// Admission Controller
	// Responsibility: Decide if execution should proceed (capacity check)
	adm := admission.NewController(cfg.AdmissionLimiter)

	// Executor
	// Responsibility: Execute user code with panic recovery + deadline enforcement
	// Dependencies: admission controller (for rejection), shutdown coordinator
	exec := execution.NewExecutor(adm, cfg.Shutdown)

	// Supervisor
	// Responsibility: Orchestrate retries, escalation, and lifecycle hooks
	// Dependencies: executor (for user code execution), hooks (for notifications)
	sup := supervisor.NewSupervisor(
		exec,
		cfg.SupervisorPolicy,
		cfg.SupervisorHooks,
	)

	return &Pipeline{
		Admission:  adm,
		Executor:   exec,
		Supervisor: sup,
	}
}

// Validate ensures pipeline configuration is sound.
//
// Validates:
// - All components initialized successfully
// - No nil references
// - Configuration consistency
func (p *Pipeline) Validate() error {
	if p == nil {
		return errPipelineNil
	}
	if p.Admission == nil {
		return errAdmissionNil
	}
	if p.Executor == nil {
		return errExecutorNil
	}
	if p.Supervisor == nil {
		return errSupervisorNil
	}
	return nil
}

// Errors
var (
	errPipelineNil   = &pipelineError{"pipeline is nil"}
	errAdmissionNil  = &pipelineError{"admission controller is nil"}
	errExecutorNil   = &pipelineError{"executor is nil"}
	errSupervisorNil = &pipelineError{"supervisor is nil"}
)

type pipelineError struct {
	msg string
}

func (e *pipelineError) Error() string {
	return "stream: " + e.msg
}

func (e *pipelineError) Is(target error) bool {
	_, ok := target.(*pipelineError)
	return ok
}
