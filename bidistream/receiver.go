package bidistream

import (
	"context"

	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 Receiver — Inbound Flow (Client → Server)
===========================================================

Receiver owns the inbound direction of a bidirection stream

Responsibilities:
- Enforce inbound lifecycle rules
- Consult Session before admitting message
- Apply ordering + backpressure
- Forward admitted messages to Engine
- Propagates failures correctly

Receiver does NOT:
- Execute user handlers
- Retry messages
- Manage outbound flow
- Decide terminal shutdown alone

Receiver is STRICTLY governed by Session.
*/

// Receiver handles inbound messages for a bidirectional stream
type Receiver[T any] struct {
	session *Session
	engine  *Engine[T]

	ordering OrderingResolver
	backp    BackpressureController
}

// NewReceiver creates a an inbound receiver
//
// All dependencies MUST be non-nil
func NewReceiver[T any](
	session *Session,
	engine *Engine[T],
	ordering OrderingResolver,
	backpressure BackpressureController,
) *Receiver[T] {

	if session == nil {
		panic("bidistream: nil session")
	}

	if engine == nil {
		panic("bidistream: nil engine")
	}

	if ordering == nil {
		panic("bidistream: nil ordering")
	}

	if backpressure == nil {
		panic("bidistream: nil backpressure")
	}

	return &Receiver[T]{
		session:  session,
		engine:   engine,
		ordering: ordering,
		backp:    backpressure,
	}
}

/*
-----------------------------------------------------------
 Inbound Receive Path
-----------------------------------------------------------
*/

// Receive admits and processes a single inbound message
//
// Contract:
// - MUST NOT be called after inbound close
// - Admission happens before execution
// - ReleaseFunc MUST be called exactly once
func (r *Receiver[T]) Receive(
	ctx context.Context,
	payload T,
	orderingKey string,
	seq uint64,
) error {

	// Session-level admission guard
	if err := r.session.AllowInbound(); err != nil {
		return err
	}

	// Ordering admission first
	orderRelease, err := r.ordering.Wait(ctx, orderingKey)
	if err != nil {
		return ErrInboundAdmissionRejected
	}

	// Backpressure admission SECOND
	acquired, err := r.backp.Acquire(ctx)
	if err != nil {
		orderRelease()
		return ErrInboundAdmissionRejected
	}

	released := false
	release := func() {
		if released {
			return
		}

		released = true
		r.backp.Release(acquired)
		orderRelease()
	}

	defer release()

	// Construct message
	msg := stream.NewMessage(ctx, payload, seq).WithOrderingKey(orderingKey)

	// Execute via engine
	if err := r.engine.Process(ctx, msg); err != nil {
		return err
	}

	return nil
}

/*
-----------------------------------------------------------
 Inbound Close
-----------------------------------------------------------
*/

// Close signals that the client has closed its send side.
func (r *Receiver[T]) Close() error {
	return r.session.ClientClose()
}
