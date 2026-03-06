package execution

import (
	"context"
	"time"

	"github.com/abhipray-cpu/grip/core"
)

// executionContext bundles the derived context
// used for running user code.
type executionContext struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// newExecutionContext derives the execution context
// with shutdown, client cancel, and deadline precedence enforced.
func newExecutionContext(
	parent context.Context,
	shutdown <-chan struct{},
	deadline time.Time,
) *executionContext {

	ctx, cancel := core.DeriveExecutionContext(parent, shutdown, deadline)

	return &executionContext{
		ctx:    ctx,
		cancel: cancel,
	}
}

// Context returns the derived execution context.
// This is the ONLY context passed to user code.
func (e *executionContext) Context() context.Context {
	return e.ctx
}

// Cancel explicitly terminates execution.
func (e *executionContext) Cancel() {
	e.cancel()
}
