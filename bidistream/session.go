package bidistream

import (
	"context"
	"sync"
)

/*
===========================================================
 Session — Bidirectional Stream Orchestrator
===========================================================

Session is the SINGLE owner of a bidirectional stream lifecycle.

Responsibilities:
- Own stream state (authoritative)
- Coordinate inbound + outbound flows
- Propagates shutdown signals
- Enforce terminal failure semantics
- Prevent illegal operations (send-after-close, double close)

Session does NOT:
- Perform ordering
- Apply backpressure
- Execute user handlers
- Know about gRPC transport details

Everything else (receiver, sender, engine) MUST go through Session
*/

// Session represents one bidirectional stream instance.
type Session struct {
	ctx    context.Context
	cancel context.CancelFunc

	state *StreamState
	opts  Options

	mu sync.Mutex // guards shutdownOnce + reason
	// shutdownReason captures why the session terminated
	shutdownReason error

	shutdownOnce sync.Once
}

// NewSession creates a new bidirectional stream session.
//
// / The returned session is NOT yet open
// Interceptor is responsible for moving it to StateOpen
func NewSession(
	parent context.Context,
	opts Options,
) *Session {

	ctx, cancel := context.WithCancel(parent)

	return &Session{
		ctx:    ctx,
		cancel: cancel,
		state:  NewStreamState(),
		opts:   opts,
	}
}

/*
-----------------------------------------------------------
 Context & State Access
-----------------------------------------------------------
*/

// Context returns the session-scoped context
// This context is cancelled on terminal shutdown
func (s *Session) Context() context.Context {
	return s.ctx
}

// State returns the current stream lifecycle state.
func (s *Session) State() State {
	return s.state.Load()
}

/*
-----------------------------------------------------------
 Lifecycle Transitions
-----------------------------------------------------------
*/

// Open transitions the session into active state.
// This must be called exactly once
func (s *Session) Open() bool {
	return s.state.Transition(StateInit, StateOpen)
}

// ClientClose signals that the client has half-closed the stream
func (s *Session) ClientClose() error {
	switch s.state.Load() {
	case StateOpen:
		if s.state.Transition(StateOpen, StateClientClosed) {
			return nil
		}

	case StateServerClosed, StateDraining, StateClosed:
		return ErrSessionClosed
	}

	return ErrSessionClosed

}

// ServerClose signals that the server has decided to stop sending
func (s *Session) ServerClose() error {
	switch s.state.Load() {

	case StateOpen:
		if s.state.Transition(StateOpen, StateServerClosed) {
			return nil
		}

	case StateClientClosed:
		// both halves closes -> draining
		s.state.Transition(StateClientClosed, StateDraining)
		return nil

	case StateDraining, StateClosed:
		return ErrSessionClosed
	}

	return ErrSessionClosed
}

/*
-----------------------------------------------------------
 Shutdown & Failure Handling
-----------------------------------------------------------
*/

// Shutdown inidicates a session-wide shutdown
// Rules:
// - May be called multiple times
// - First caller wins the shutdown reason
// - Terminal failures force immediate closure
func (s *Session) Shutdown(reason error, terminal bool) {
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		s.shutdownReason = reason
		s.mu.Unlock()

		// Terminal failure skips draining
		if terminal {
			s.state.v.Store(int32(StateClosed))
			s.cancel()
			return
		}

		// Non-terminal shutdown -> draining
		for {
			cur := s.state.Load()
			switch cur {

			case StateOpen, StateClientClosed, StateServerClosed:
				if s.state.Transition(cur, StateDraining) {
					s.cancel()
					return
				}

			case StateDraining, StateClosed:
				s.cancel()
				return

			default:
				s.cancel()
				return
			}
		}
	})
}

// ShutdownReason returns the reason for shutdown if any
func (s *Session) ShutdownReason() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.shutdownReason
}

/*
-----------------------------------------------------------
 Admission Guards (Used by Receiver / Sender)
-----------------------------------------------------------
*/

// AllowInbound reports whether inbound messages may be accepted
func (s *Session) AllowInbound() error {
	// Shutdown always wins
	if s.ctx.Err() != nil {
		return ErrSessionClosed
	}

	switch s.state.Load() {
	case StateOpen, StateServerClosed:
		return nil
	case StateClientClosed:
		return ErrInboundClosed
	default:
		return ErrSessionClosed
	}
}

// AllowOutbound reports whether outbound may be sent
func (s *Session) AllowOutbound() error {
	// Shutdown always wins
	if s.ctx.Err() != nil {
		return ErrSessionClosed
	}

	switch s.state.Load() {
	case StateOpen, StateClientClosed:
		return nil
	case StateServerClosed:
		return ErrOutboundClosed
	default:
		return ErrSessionClosed
	}
}

/*
-----------------------------------------------------------
 Drain Completion
-----------------------------------------------------------
*/

// MarkDrained transitions draining -> closed
// Safe to call mutiple times
func (s *Session) MarkDrained() {
	for {
		curr := s.state.Load()

		if curr == StateDraining {

			if s.state.Transition(StateDraining, StateClientClosed) {
				return
			}
			continue
		}
		return
	}
}
