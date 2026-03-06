package bidistream

import (
	"context"

	"github.com/abhipray-cpu/grip/internal/stream"
	"github.com/abhipray-cpu/grip/streaming"
)

/*
===========================================================
 Noop Ordering — Internal Utility
===========================================================

noopOrdering satisfies streaming.OrderingPolicy but performs
no ordering or gating.

Why this exists:
- Receiver/Sender already enforce ordering
- stream.Engine requires an OrderingPolicy
- We must NOT double-enforce ordering

This ordering:
- Never blocks
- Never errors
- Always allows execution
*/

type noopOrdering struct{}

func (noopOrdering) Wait(ctx context.Context) (stream.ReleaseFunc, error) {
	return func() {}, nil
}

func (noopOrdering) Close() {}

// NoopOrdering returns an [streaming.OrderingPolicy] that always
// admits without blocking. Use this when constructing a bidistream
// [Engine] — ordering is already enforced by Receiver / Sender.
func NoopOrdering() streaming.OrderingPolicy {
	return noopOrdering{}
}
