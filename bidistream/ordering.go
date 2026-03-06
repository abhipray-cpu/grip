package bidistream

import (
	"context"

	"github.com/abhipray-cpu/grip/streaming"
)

/*
===========================================================
 Ordering Resolver — Bidirectional Stream
===========================================================

This is a thin abstraction over existing ordering primitives.

It exists ONLY to:
- Decouple bidistream from concrete ordering implementations
- Allow independent ordering for inbound and outbound flows
- Preserve testability and extensibility

*/

type OrderingResolver interface {
	// Wait blocks (or gates) until ordering allows execution.
	// The returned [streaming.ReleaseFunc] MUST be called exactly once.
	Wait(ctx context.Context, key string) (streaming.ReleaseFunc, error)

	// Close permanently shuts down the ordering domain.
	// After Close, all Wait calls MUST fail.
	Close()
}
