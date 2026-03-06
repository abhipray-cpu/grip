package stream

import "context"

// Message represents a single unit of work
// flowing through the stream engine.
type Message[T any] struct {
	// Payload is the user provided value
	Payload T

	// Ctx is the request-scoped context
	// Used for cancellation, deadlines, tracing
	Ctx context.Context

	// Meta contains engine-controlled metadata
	Meta MetaData
}

// MetaData contains all non-payload information
// required for correct stream behavior.
type MetaData struct {
	// Attempt is the current processing attempt.
	// Starts at 0 for the first delivery.
	Attempt int

	// MaxAttempts defines retry budget.
	// 0 means retries disabled.
	MaxAttempts int

	// OrderingKey is used for keyed ordering.
	// Empty string means unkeyed (global ordering).
	OrderingKey string

	// Sequence is a monotonically increasing
	// stream-wide identifier.
	// Used for debugging, tracing and ordering audits.
	Sequence uint64
}

func NewMessage[T any](
	ctx context.Context,
	payload T,
	seq uint64,
) Message[T] {
	if ctx == nil {
		ctx = context.Background()
	}

	return Message[T]{
		Payload: payload,
		Ctx:     ctx,
		Meta: MetaData{
			Attempt:     0,
			MaxAttempts: 0,
			Sequence:    seq,
		},
	}
}

// Metadata helpers

// WithOrderingKey returns a copy of message
// with ordering key attached.
func (m Message[T]) WithOrderingKey(key string) Message[T] {
	m.Meta.OrderingKey = key
	return m
}

// WithMaxAttempts returns a copy of message
// with retry budget attached.
func (m Message[T]) WithMaxAttempts(n int) Message[T] {
	if n < 0 {
		n = 0
	}
	m.Meta.MaxAttempts = n
	return m
}

// NextAttempt returns a copy of message
// incremented to the next retry attempt.
func (m Message[T]) NextAttempt() Message[T] {
	m.Meta.Attempt++
	return m
}

// CanRetry reports whether the message
// is allowed another attempt.
func (m Message[T]) CanRetry() bool {
	if m.Meta.MaxAttempts == 0 {
		return false
	}

	return m.Meta.Attempt < m.Meta.MaxAttempts
}
