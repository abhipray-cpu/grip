package execution

import (
	"context"
	"errors"

	"github.com/abhipray-cpu/grip/core"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
)

// Result represents the final execution outcome.
type Result struct {
	Err          error
	Kind         ierrors.Kind
	CancelSource core.CancellationSource
	Completed    bool
}

// BuildResult normalizes execution outcome.
func BuildResult(ctx context.Context, execErr error) Result {
	var res Result

	if ctx.Err() != nil {
		res.Err = ctx.Err()
		res.Kind = ierrors.Classify(ctx.Err())
		// Try the attributed source first (set by DeriveExecutionContext).
		// Fall back to inferring from the raw error type when the context
		// is a plain stdlib context that has no contextMeta attached
		// (e.g. the early-exit path where execution context was never built).
		res.CancelSource = core.CancellationSourceOf(ctx)
		if res.CancelSource == core.SourceUnknown {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				res.CancelSource = core.SourceDeadlineExceeded
			} else if errors.Is(ctx.Err(), context.Canceled) {
				res.CancelSource = core.SourceClientCancel
			}
		}
		res.Completed = false
		return res
	}

	if execErr != nil {
		res.Err = execErr
		res.Kind = ierrors.Classify(execErr)
		res.Completed = false
		return res
	}

	res.Completed = true
	return res
}
