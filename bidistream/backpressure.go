package bidistream

import "context"

/*
===========================================================
 Backpressure Controller — Bidirectional Stream
===========================================================

This is a thin abstraction over existing backpressure controllers.

Purpose:
- Allow inbound and outbound flows to have independent pressure domains
- Prevent coupling between send and recv paths
- Enable reuse of existing backpressure implementations

*/

type BackpressureController interface {
	// Acquire attempts to admit one unit of work.
	// On success, returns an opaque token that MUST be released.
	Acquire(ctx context.Context) (any, error)

	// Release releases a previously acquired token.
	Release(token any)
}
