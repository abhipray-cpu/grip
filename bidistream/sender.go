package bidistream

import (
	"context"

	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 Sender — Outbound Flow (Server → Client)
===========================================================

Sender owns the outbound direction of bidirectional stream

Responsibilities:
- Enforce outbound lifecycle rules
- Consult session before sending messages
- Apply ordering + backpressure independently of inbound flow
- Execute outbound handlers via Engine
- Propagates failures correctly

Sender DOES NOT:
- Receive client messages
- Retry messages
- Manage inbound flow
- Decide terminal shutdown alone

Sender is strictly governed by Session
*/

// Sender handles outbound messages for a bidirectional stream.
type Sender[T any] struct {
	session *Session
	engine  *Engine[T]

	ordering OrderingResolver
	backp    BackpressureController
}

// NewSender creates an outbound sender.
//
// All dependencies MUST be non-nil.
func NewSender[T any](
	session *Session,
	engine *Engine[T],
	ordering OrderingResolver,
	backpressure BackpressureController,
) *Sender[T] {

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

	return &Sender[T]{
		session:  session,
		engine:   engine,
		ordering: ordering,
		backp:    backpressure,
	}
}

/*
-----------------------------------------------------------

	Outbound Send Path

-----------------------------------------------------------

Send admits and processes a single outbound message
//
// Contract:
// - MUST NOT be called after outbound close
// - Admission happens before execution
// - ReleaseFunc MUST be called exactly once
*/
func (s *Sender[T]) Send(
	ctx context.Context,
	payload T,
	orderingKey string,
	seq uint64,
) error {

	// Session-level admission guard
	if err := s.session.AllowOutbound(); err != nil {
		return err
	}

	// Ordering admission FIRST
	orderRelease, err := s.ordering.Wait(ctx, orderingKey)
	if err != nil {
		return ErrOutboundBackPressure
	}

	// Backpressure Admission SECOND
	acquired, err := s.backp.Acquire(ctx)
	if err != nil {
		orderRelease()
		return ErrOutboundBackPressure
	}

	// Safe release (only after both admission succeed)
	released := false
	release := func() {
		if released {
			return
		}

		released = true
		s.backp.Release(acquired)
		orderRelease()
	}

	defer release()

	// Construct message
	msg := stream.NewMessage(ctx, payload, seq).
		WithOrderingKey(orderingKey)

	// Execute via engine
	if err := s.engine.Process(ctx, msg); err != nil {
		s.handleFailure(err)
		return err
	}

	return nil
}

// Close signals that the server has closed its send side.
func (s *Sender[T]) Close() error {
	return s.session.ServerClose()
}

// handleFailure applies outbound failure propagation rules.
func (s *Sender[T]) handleFailure(err error) {
	if err == nil {
		return
	}

	// Panic is always terminal
	if err == ErrPanicRecovered {
		s.session.Shutdown(err, true)
		return
	}

	// Ordering violations are terminal
	if err == ErrOrderingBroken {
		s.session.Shutdown(err, true)
		return
	}

	// Outbound failures are ALWAYS terminal
	s.session.Shutdown(err, true)
}
