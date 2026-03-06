package bidistream

import (
	"context"

	"github.com/abhipray-cpu/grip/internal/stream"
	"github.com/abhipray-cpu/grip/streaming"
)

/*
===========================================================
 Engine — Bidirectional Stream
===========================================================

Engine is a thin execution wrapper over internal/stream.Engine.

Responsibilities:
- Execute admitted messages
- Delegate retries to stream.Supervisor
- Return execution result to Receiver / Sender

Engine does NOT:
- Implement retry logic
- Enforce ordering
- Enforce backpressure
- Handle shutdown decisions
*/

// Engine executes messages for a bidirectional stream.
type Engine[T any] struct {
	engine *stream.Engine[T]
}

// NewEngine constructs a bidistream engine.
//
// ordering controls message admission. In bidistream this is
// typically a no-op ordering because admission is already
// handled by Receiver / Sender. Use [NoopOrdering] for this.
//
// handler processes individual stream messages.
// Use [streaming.Handler] to define one.
func NewEngine[T any](
	ordering streaming.OrderingPolicy,
	handler streaming.Handler[T],
) *Engine[T] {

	if ordering == nil {
		panic("bidistream: nil ordering")
	}
	if handler == nil {
		panic("bidistream: nil handler")
	}

	return &Engine[T]{
		engine: stream.NewEngine(ordering, handler),
	}
}

// Process executes a single admitted message.
//
// Contract:
// - Ordering and backpressure already enforced upstream
// - Retry semantics handled internally by stream.Engine
func (e *Engine[T]) Process(
	ctx context.Context,
	msg streaming.Message[T],
) error {
	return e.engine.Process(ctx, msg)
}

/*
-----------------------------------------------------------
 Shutdown
-----------------------------------------------------------
*/

// Close prevents further execution.
func (e *Engine[T]) Close() {
	e.engine.Close()
}
