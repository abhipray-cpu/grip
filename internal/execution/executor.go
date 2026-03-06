package execution

import (
	"context"
	"errors"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
)

// Executor is the ONLY component allowed to run user code.
type Executor struct {
	admission *admission.Controller
	shutdown  core.ShutdownCoordinator
}

func NewExecutor(
	admission *admission.Controller,
	shutdown core.ShutdownCoordinator,
) *Executor {
	return &Executor{
		admission: admission,
		shutdown:  shutdown,
	}
}

func (e *Executor) Execute(
	exec core.Execution,
	fn func(context.Context) error,
) Result {

	// ----------------------------
	// Step 1: Deadline policy
	// ----------------------------
	admissionCtx, postDeadline :=
		ApplyDeadlinePolicy(exec.Ctx, exec.Guarantees.DeadlinePolicy)

	// ----------------------------
	// Step 2: Admission
	// ----------------------------
	acquired, admitErr := e.admission.Admit(core.Execution{
		Ctx:        admissionCtx,
		Guarantees: exec.Guarantees,
	})

	if admitErr != nil && errors.Is(admitErr, ierrors.ErrAdmissionRejected) {
		return BuildResult(admissionCtx, admitErr)
	}

	signalErr := admitErr

	guard := newGuard(e.admission, acquired)
	defer guard.Release()

	// ----------------------------
	// Step 3: Reapply deadline
	// ----------------------------
	runCtx := admissionCtx
	var cancelDeadline func() = func() {}

	if !postDeadline.IsZero() {
		runCtx, cancelDeadline = ReapplyDeadline(admissionCtx, postDeadline)
	}
	defer cancelDeadline()

	if runCtx.Err() != nil {
		return BuildResult(runCtx, runCtx.Err())
	}

	// ----------------------------
	// Step 4: Derive execution context
	// ----------------------------
	var execDeadline time.Time

	switch exec.Guarantees.DeadlinePolicy {
	case core.DeadlineAfterAdmission:
		execDeadline = postDeadline
	case core.DeadlineBeforeAdmission:
		execDeadline = timeFromContext(runCtx)
	default:
		execDeadline = time.Time{}
	}

	execCtx := newExecutionContext(
		runCtx,
		e.shutdown.Done(),
		execDeadline,
	)
	defer execCtx.Cancel()

	// ----------------------------
	// Step 5: Enforced execution
	// ----------------------------
	done := make(chan error, 1)

	go func() {
		done <- runSafely(func() error {
			return fn(execCtx.Context())
		})
	}()

	var err error
	select {
	case err = <-done:
	case <-execCtx.Context().Done():
		err = execCtx.Context().Err()
	}

	// ----------------------------
	// Step 6: Admission signal wins
	// ----------------------------
	if signalErr != nil {
		return BuildResult(execCtx.Context(), signalErr)
	}

	return BuildResult(execCtx.Context(), err)
}
