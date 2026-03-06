package supervisor

import (
	"context"
	"time"

	"github.com/abhipray-cpu/grip/core"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
	"github.com/abhipray-cpu/grip/internal/execution"
)

// ExecutorRunner is the minimal interface Supervisor depends on.
// This avoids tight coupling and allows mocking in tests.
type ExecutorRunner interface {
	Execute(exec core.Execution, fn func(context.Context) error) execution.Result
}

// Supervisor orchestrates execution using policies.
// It NEVER executes user code directly.
type Supervisor struct {
	executor ExecutorRunner
	policy   SupervisorPolicy
	hooks    Hooks
}

// NewSupervisor constructs a Supervisor.
func NewSupervisor(
	executor ExecutorRunner,
	policy SupervisorPolicy,
	hooks Hooks,
) *Supervisor {
	return &Supervisor{
		executor: executor,
		policy:   policy,
		hooks:    hooks,
	}
}

// Run executes an execution under supervision.
//
// Contract:
// - fn is passed THROUGH to executor, never called directly
// - retries, restarts, escalation handled here
func (s *Supervisor) Run(
	ctx context.Context,
	exec core.Execution,
	fn func(context.Context) error,
) execution.Result {

	attempt := 0

	s.hooks.start(ctx)

	for {
		// Delegate execution to Executor
		res := s.executor.Execute(exec, fn)

		// Classify failure
		kind := classifyFailure(res)

		// Success path
		if kind == FailureSuccess {
			s.hooks.success(ctx)
			return res
		}

		s.hooks.failure(ctx, kind)

		// Retry logic
		if s.policy.ShouldRetry(kind, attempt) {
			attempt++
			s.hooks.retry(ctx, attempt)

			if s.policy.Backoff != nil {
				delay := s.policy.Backoff.NextDelay(attempt)
				if delay > 0 {
					select {
					case <-time.After(delay):
					case <-ctx.Done():
						return res
					}
				}
			}

			continue
		}

		// Escalation decision
		retriesExhausted := attempt >= s.policy.Retry.MaxRetries
		if s.policy.ShouldEscalate(kind, retriesExhausted) {
			s.hooks.giveUp(ctx, kind)
			return res
		}

		// Restart logic (non-escalating)
		if s.policy.ShouldRestart(kind) {
			attempt = 0
			continue
		}

		// Final give-up
		s.hooks.giveUp(ctx, kind)
		return res
	}
}

// classifyFailure maps executor result → supervisor failure kind.
func classifyFailure(res execution.Result) FailureKind {

	if res.Completed {
		return FailureSuccess
	}

	switch res.CancelSource {
	case core.SourceClientCancel:
		return FailureCancelled
	case core.SourceDeadlineExceeded:
		return FailureDeadline
	case core.SourceServerShutdown:
		return FailureShutdown
	}

	if res.Kind == ierrors.KindPanic {
		return FailurePanic
	}

	if res.Err != nil {
		return FailureErr
	}

	return FailureErr
}
