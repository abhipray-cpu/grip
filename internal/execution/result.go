package execution

import (
	"context"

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
		res.CancelSource = core.CancellationSourceOf(ctx)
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
