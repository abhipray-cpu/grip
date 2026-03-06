package bidistream

import "errors"

/*
===========================================================
 Errors — Bidirectional Stream
===========================================================

This file defines ALL errors used by the bidirectional stream layer:

Rules:
- Errors are values, not control flow
- Errors represent invariant violations or terminal states
- Classification happens elsewhere (engine/supervisor)
*/

/*
-----------------------------------------------------------
 Session / Lifecycle Errors
-----------------------------------------------------------
*/

var (
	// ErrSessionClosed is returned when any operation is attempted
	// after the session has fully terminated.
	ErrSessionClosed = errors.New("bidistream: session closed")

	// ErrShutdownInProgress indicates shutdown has begun but
	// draining may still be happening.
	ErrShutdownInProgress = errors.New("bidistream: shutdown in progress")
)

/*
-----------------------------------------------------------
 Inbound Flow Errors (Recv side)
-----------------------------------------------------------
*/

var (
	// ErrIboundCloses means client has half-closed the stream
	// and no further Recv is allowed
	ErrInboundClosed = errors.New("bidistream: inbound flow is closed")

	// ErrIboundAdmissionRejected means ordering or backpressure
	// rejected the inbound message.
	ErrInboundAdmissionRejected = errors.New("bidistream: inbound admission rejected")
)

/*
-----------------------------------------------------------
 Outbound Flow Errors (Send side)
-----------------------------------------------------------
*/

var (
	// ErrOutboundClosed means server has closed its send side.
	ErrOutboundClosed = errors.New("bidistream: outbound flow closed")

	// ErrOutboundBackpressure means send-side backpressure
	// rejected the message
	ErrOutboundBackPressure = errors.New("bidistream: outbound backpressure")
)

/*
-----------------------------------------------------------
 Ordering Errors
-----------------------------------------------------------
*/

var (
	// ErrOrderingBroken inidicates ordering guarantees
	// can no longer be maintained.
	//
	// This is always terminal
	ErrOrderingBroken = errors.New("bidistream: ordering broken")
)

/*
-----------------------------------------------------------
 Failure Semantics
-----------------------------------------------------------
*/

var (
	// ErrTerminalFailure indiciates a failure that MUST
	// terminate the entire session
	ErrTerminalFailure = errors.New("bidistream: terminal failure")

	// ErrNonTerminalFailure indicates a failure confined
	// to one direction.
	ErrNonTerminalFailure = errors.New("bidistream: non-terminal failure")
)

/*
-----------------------------------------------------------
 Panic Safety
-----------------------------------------------------------
*/

var (
	// ErrPanicRecovered indicates a panic was caught inside
	// the execution path.
	//
	// Panics are ALWAYS terminal.
	ErrPanicRecovered = errors.New("bidistream: panic recovered")
)
