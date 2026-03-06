package clientstream

import (
	"context"
	"sync/atomic"

	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 Receiver — Client-side Stream Intake
===========================================================

Responsibilities:
- Accept messages from client stream
- Assign sequence numbers
- Apply admission via Gate (ordering + backpressure + shutdown)
- Forward messages to Engine

Receiver does NOT:
- Retry messages
- Perform ordering itself
- Execute user logic
- Interpret failures
*/

type Receiver[T any] struct {
	engine *Engine[T]
	gate   *Gate

	seq    atomic.Uint64
	closed atomic.Bool
}

func NewReceiver[T any](
	engine *Engine[T],
	gate *Gate,
) *Receiver[T] {

	if engine == nil {
		panic("clientstream: nil engine")
	}

	if gate == nil {
		panic("clientstream: nil gate")
	}

	return &Receiver[T]{
		engine: engine,
		gate:   gate,
	}
}

// Receive accepts a single message from the client stream.
func (r *Receiver[T]) Receive(
	ctx context.Context,
	payload T,
	orderingKey string,
) error {

	// Fast-fail if receiver is closed
	if r.closed.Load() {
		return stream.ErrStreamClosed
	}

	// Admission (ordering + backpressure + shutdown)
	release, err := r.gate.Admit(ctx, orderingKey)
	if err != nil {
		return err
	}
	defer release()

	// Assign sequence number (monotonic)
	seq := r.seq.Add(1) - 1

	msg := stream.NewMessage(ctx, payload, seq).
		WithOrderingKey(orderingKey)

	// Delegate execution
	return r.engine.Process(ctx, msg)
}

// Close signals that no further messages will be accepted.
// Safe to call multiple times.
func (r *Receiver[T]) Close() {
	r.closed.Store(true)
}
