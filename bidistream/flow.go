package bidistream

/*
===========================================================
 Flow Model — Bidirectional Stream
===========================================================

This file defines the *contract* for a Grip bidirectional stream.

It intentionally contains:
- No goroutines
- No channels
- No gRPC code
- No execution logic

Its purpose is to document and enforce invariants that all
other components MUST follow.

*/

/*
-----------------------------------------------------------
 Core Concepts
-----------------------------------------------------------

A bidirectional stream in Grip is modeled as TWO independent,
but coordinated, unidirectional flows:

1) Inbound Flow  (client → server)
2) Outbound Flow (server → client)

Each flow has:
- Its own ordering
- Its own backpressure
- Its own execution lifecycle

The two flows are *logically independent* but share:
- A common session
- A common shutdown signal
- Terminal failure propagation
*/

type Direction int

const (
	Inbound Direction = iota
	Outbound
)

/*
-----------------------------------------------------------
 Flow State
-----------------------------------------------------------

Each direction can be in one of these states.

Rules:
- Transitions are monotonic
- Closes in terminal
*/

type FlowState int

const (
	FlowOpen FlowState = iota
	FlowClosing
	FlowClosed
)

/*
-----------------------------------------------------------
 Session Ownership Rules
-----------------------------------------------------------

The Session is the ONLY owner of:
- Stream lifecycle
- Shutdown propogation
- Half-close coordination

No other component may:
- Close the stream
- Signal shutdown
- Decide termination
*/

type FlowRole string

const (
	RoleInterceptor FlowRole = "interceptor"
	RoleReceiver    FlowRole = "receiver"
	RoleSender      FlowRole = "sender"
	RoleEngine      FlowRole = "engine"
	RoleSupervisor  FlowRole = "supervisor"
)

/*
-----------------------------------------------------------
 Inbound Flow Invariants (Client → Server)
-----------------------------------------------------------

Inbound flow is responsible for:
- Receiving messages from transport
- Ordering enforcement
- Backpressure enforcement
- Passing admitted messages to Engine

Rules:

1) Inbound admission MUST happen before execution
2) Ordering MUST be enforced BEFORE backpressure.
3) Once inbound is closed:
	- No further Recv is allowed
	- Pending messages MAY finish (configurable)
4) Inbound failure MAY:
	- Terminate outbound (terminal)
	- OR leave outbound open (non-terminal)
*/

type InboundVariant struct{}

/*
---------------------------------------------------------
 Outbound Flow Invariants (Server → Client)
-----------------------------------------------------------

Outbound flow is responsbile for:
- Ordering response
- Enforcing backpressure on Send
- Writing to transport

Rules:

1) Outbound execution MUSt respect ordering.
2) Sedn MUST NOT block inbound admission.
3) Once outbound is closed:
	- No further Send is allowed
4) Outbound failure MUST terminate the session.
*/

type OutboundInvariant struct{}

/*
-----------------------------------------------------------
 Shutdown Semantics
-----------------------------------------------------------

Shutdown is session-scoped.

Source of shutdown:
- Client half-close
- Server half-close
- Terminal failure (either direction)
- Context cancellation

Rules:

1) Shutdown signal is broadcasted exactly once.
2) After shutdown:
	- No new admission (either direction)
	- In-flight work MAY drain (configurable)
3) Shutdown order:
	Interceptor -> Session -> Flows -> Engine -> Supervisor
*/

type ShutdownInvariant struct{}

/*
-----------------------------------------------------------
 Failure Propagation Rules
-----------------------------------------------------------

Failures are classified BEFORE propogation.

Rules:

1) Non-terminal failure in one direction:
	- Does NOT automatically kill the other direction
2) Terminal failure:
	- Terminates the entire session
3) Panic:
	- Is always terminal
4) Ordering violations:
	- Are terminal
*/

type FailureInvariant struct{}

/*
-----------------------------------------------------------
 What This File Guarantees
-----------------------------------------------------------

If all other components obey these contracts:

- No deadlocks between send/recv
- No cross-direction backpressure coupling
- No double shutdowns
- No send-after-close bugs
- Deterministic termination behavior

If behavior feels "weird", check this file first.
*/
