package bidistream

import "sync/atomic"

/*
===========================================================
 Stream State — Bidirectional Stream Lifecycle
===========================================================

This file defines the authoritative lifecycle state machine
for a bidirectional gRPC stream.

Purpose:
- Make a stream lifecycle explicit and race-safe
- Enforce legal state transitions
- Prevent invalid operations (send-after-close, double close)
- Act as the single source of truth for stream termination

Every other component consults this state.
No other component owns lifecycle.
*/

// State represents the lifecycle phase of a bidirectional stream.
type State int32

const (
	// StateInit indicates the stream object has been constructed
	// but has not yet started processing messages.
	StateInit State = iota

	// StateOpen indicates both client and server may send messages.
	StateOpen

	// StateClientClosed indicates the client has sent EOF.
	// The server may still send responses.
	StateClientClosed

	// StateServerClosed indicates the server has decided to stop sending.
	// The client may still be sending messages.
	StateServerClosed

	// StateDraining indicates no new messages are accepted.
	// In-flight work is allowed to complete.
	StateDraining

	// StateClosed indicates the stream is fully terminated.
	// No further operations are permitted.
	StateClosed
)

// ---------------------------------------------------------
// StreamState
// ---------------------------------------------------------

// StreamState wraps an atomic lifecycle state.
// It MUST be used by all bidirectional stream components.
type StreamState struct {
	v atomic.Int32
}

// NewStreamState initializes the stream in StateInit.
func NewStreamState() *StreamState {
	s := &StreamState{}
	s.v.Store(int32(StateInit))
	return s
}

// Load returns the current stream state.
func (s *StreamState) Load() State {
	return State(s.v.Load())
}

// Transition performs an atomic state transition.
//
// Rules:
// - Current state MUST match `from`
// - Transition MUST be explicitly allowed
// - Terminal states are immutable
//
// Returns true if the transition succeeded.
func (s *StreamState) Transition(from, to State) bool {
	// Fast-path: must currently be in `from`
	if s.Load() != from {
		return false
	}

	// Enforce FSM rules
	switch from {

	case StateInit:
		if to != StateOpen {
			return false
		}

	case StateOpen:
		if to != StateClientClosed && to != StateServerClosed {
			return false
		}

	case StateClientClosed:
		if to != StateDraining {
			return false
		}

	case StateServerClosed:
		if to != StateDraining {
			return false
		}

	case StateDraining:
		if to != StateClosed {
			return false
		}

	case StateClosed:
		// Terminal state
		return false
	}

	return s.v.CompareAndSwap(int32(from), int32(to))
}

// ---------------------------------------------------------
// State Queries (Convenience Helpers)
// ---------------------------------------------------------

// IsOpen reports whether the stream is fully open for traffic.
func (s *StreamState) IsOpen() bool {
	return s.Load() == StateOpen
}

// IsClientClosed reports whether the client has closed its side.
func (s *StreamState) IsClientClosed() bool {
	return s.Load() == StateClientClosed
}

// IsServerClosed reports whether the server has closed its side.
func (s *StreamState) IsServerClosed() bool {
	return s.Load() == StateServerClosed
}

// IsDraining reports whether the stream is draining in-flight work.
func (s *StreamState) IsDraining() bool {
	return s.Load() == StateDraining
}

// IsTerminal reports whether the stream is fully terminated.
func (s *StreamState) IsTerminal() bool {
	return s.Load() == StateClosed
}
