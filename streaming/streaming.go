// Package streaming exposes the public types for GRIP's streaming RPC engine.
//
// These types are used by [clientstream] and [bidistream] packages.
// Import this package if you need to provide a custom [Handler],
// [OrderingPolicy], or work with [Message] directly.
//
// Quick start:
//
//	handler := func(ctx context.Context, msg streaming.Message[*pb.Request]) error {
//	    // process msg.Payload
//	    return nil
//	}
//
// See also: [clientstream], [bidistream].
package streaming

import (
	"context"

	"github.com/abhipray-cpu/grip/internal/stream"
)

// Handler processes a single stream message.
//
// Implementations MUST:
//   - Respect ctx.Done() for cancellation
//   - Be idempotent per attempt when possible
//   - Return nil on success, error on failure
type Handler[T any] = stream.Handler[T]

// Message represents a single unit of work flowing through the stream engine.
type Message[T any] = stream.Message[T]

// MetaData contains engine-controlled metadata for a stream message.
type MetaData = stream.MetaData

// ReleaseFunc MUST be called after an ordering slot has been consumed.
type ReleaseFunc = stream.ReleaseFunc

// OrderingPolicy controls admission ordering for stream messages.
type OrderingPolicy = stream.OrderingPolicy

// KeyedOrderingPolicy provides per-key ordering for stream messages.
type KeyedOrderingPolicy = stream.KeyedOrderingPolicy

// NewMessage creates a new stream [Message] with the given payload and
// sequence number.
func NewMessage[T any](ctx context.Context, payload T, seq uint64) Message[T] {
	return stream.NewMessage(ctx, payload, seq)
}

// Errors re-exported for external consumers.
var (
	// ErrOrderingClosed is returned when ordering is closed (shutdown initiated).
	ErrOrderingClosed = stream.ErrOrderingClosed

	// ErrQueueFull is returned when the ordering queue capacity is exceeded.
	ErrQueueFull = stream.ErrQueueFull

	// ErrInvalidKey is returned when the ordering key is invalid.
	ErrInvalidKey = stream.ErrInvalidKey
)

// NewFIFOOrdering creates a FIFO admission ordering policy.
//
// Capacity limits the number of messages waiting for admission.
// 0 means unbounded.
func NewFIFOOrdering(capacity int) OrderingPolicy {
	return stream.NewFIFOOrdering(capacity)
}

// NewKeyedFIFOOrdering creates a per-key FIFO admission ordering policy.
//
// Capacity limits per-key queue depth. 0 means unbounded.
func NewKeyedFIFOOrdering(capacity int) KeyedOrderingPolicy {
	return stream.NewKeyedFIFOOrdering(capacity)
}
