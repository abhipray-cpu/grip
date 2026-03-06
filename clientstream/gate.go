package clientstream

import (
	"context"

	"github.com/abhipray-cpu/grip/backpressure"
	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/stream"
	"github.com/abhipray-cpu/grip/streaming"
)

/*
Gate is the single admission point for client-stream messages.

Responsibilities:
- Enforce ordering guarantees
- Enforce backpressure
- Respect shutdown
- Respect context cancellation

Gate does NOT:
- Execute handlers
- Retry messages
- Interpret failures
*/
// OrderingResolver abstracts ordering strategy.
// It supports both global FIFO and keyed FIFO ordering.
//
// Implementations must return a [streaming.ReleaseFunc] that
// the caller MUST invoke exactly once after processing completes.
type OrderingResolver interface {
	Wait(ctx context.Context, key string) (streaming.ReleaseFunc, error)
	Close()
}

type Gate struct {
	ordering     OrderingResolver
	backpressure *backpressure.Controller
	shutdown     core.ShutdownCoordinator
}

func NewGate(
	ordering OrderingResolver,
	backpressure *backpressure.Controller,
	shutdown core.ShutdownCoordinator,
) *Gate {

	if ordering == nil {
		panic("clientstream: nil ordering resolver")
	}

	if backpressure == nil {
		panic("clientstream: nil backpressure controller")
	}

	if shutdown == nil {
		panic("clientstream: nil shutdown coordinator")
	}

	return &Gate{
		ordering:     ordering,
		backpressure: backpressure,
		shutdown:     shutdown,
	}
}

// Admit decides whether a message may enter execution.
//
// Contract:
// - If error != nil → message MUST NOT execute
// - If error == nil → caller MUST call returned ReleaseFunc exactly once
func (g *Gate) Admit(
	ctx context.Context,
	orderingKey string,
) (stream.ReleaseFunc, error) {

	// Shutdown fast path
	select {
	case <-g.shutdown.Done():
		return nil, stream.ErrStreamClosed
	default:
	}

	// Ordering admission (key-aware)
	orderRelease, err := g.ordering.Wait(ctx, orderingKey)
	if err != nil {
		return nil, err
	}

	// Backpressure admission
	acquired, err := g.backpressure.Acquire(ctx)
	if err != nil {
		orderRelease()
		return nil, err
	}

	released := false

	return func() {
		if released {
			return
		}
		released = true

		// Unwind in reverse order
		g.backpressure.Release(acquired)
		orderRelease()
	}, nil
}
