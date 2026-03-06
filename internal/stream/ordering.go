package stream

import (
	"context"
	"errors"
)

// Ordering controls admission into execution.
var (
	// Returned when ordering is closed(shutdown initiated).
	ErrOrderingClosed = errors.New("stream: ordering closed")

	// Returned when queue capacity is exceeded.
	ErrQueueFull = errors.New("stream: ordering queue full")

	// Invalid key error
	ErrInvalidKey = errors.New("stream: the ordering key is invalid")
)

// ReleaseFunc MUST be called explicitly once
// to signal that execution has completed.
type ReleaseFunc func()

// OrderingPolicy controls admission ordering.
type OrderingPolicy interface {
	// Wait blocks until execution is allowed or rejected.
	Wait(ctx context.Context) (ReleaseFunc, error)

	// Close prevents new admission and unblocks waiters.
	Close()
}

// KeyedOrderingPolicy provides key-scoped ordering.
type KeyedOrderingPolicy interface {
	Wait(ctx context.Context, key string) (ReleaseFunc, error)
	Close()
}

// Drainer allows graceful shutdown waiting.
type Drainer interface {
	Drain(ctx context.Context) error
}
