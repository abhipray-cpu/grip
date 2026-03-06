package clientstream

import (
	"context"

	"github.com/abhipray-cpu/grip/internal/stream"
	"github.com/abhipray-cpu/grip/streaming"
)

/*
===========================================================
 Engine — Client Stream Execution Core
===========================================================

Responsibilities:
- Execute admitted messages
- Apply retry semantics via stream.Supervisor
- Classify failures
- Decide stream termination

Engine does NOT:
- Perform admission (Gate)
- Assign sequence numbers (Receiver)
- Handle gRPC transport (Interceptor)
*/

type Engine[T any] struct {
	supervisor *stream.Supervisor[T]
}

// NewEngine creates a client-stream execution engine.
//
// handler processes individual stream messages.
// Use [streaming.Handler] to define one.
func NewEngine[T any](handler streaming.Handler[T]) *Engine[T] {
	if handler == nil {
		panic("clientstream: nil handler")
	}

	return &Engine[T]{
		supervisor: stream.NewSupervisor(handler),
	}
}

// Process executes a single admitted message.
//
// Contract:
// - ctx is already admission-approved
// - message.Sequence already assigned
// - message.Meta.Attempt starts at 0
func (e *Engine[T]) Process(
	ctx context.Context,
	msg streaming.Message[T],
) error {

	// Delegate execution + retries to supervisor
	err := e.supervisor.Execute(ctx, msg)

	kind := ClassifyFailure(err)

	switch {
	case kind == FailureNone:
		return nil

	case IsTerminal(kind):
		// terminal failures must surface immediately
		return err

	default:
		// non-terminal failures propagate to caller
		return err
	}
}
