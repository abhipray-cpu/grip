package serverstream

import (
	"context"
	"sync"

	ierrors "github.com/abhipray-cpu/grip/internal/errors"
	"google.golang.org/grpc"
)

// Stream wraps grpc.ServerStream and provides
// context-aware, shutdown-safe send semantics.
type Stream struct {
	ss  grpc.ServerStream
	ctx context.Context

	mu     sync.Mutex
	closed bool
}

func NewStream(ctx context.Context, ss grpc.ServerStream) *Stream {
	return &Stream{
		ss:  ss,
		ctx: ctx,
	}
}

// Context returns the execution context associated with the stream.
func (s *Stream) Context() context.Context {
	return s.ctx
}

// Send sends a message to the client.
// It respects context cancellation and server shutdown.
func (s *Stream) Send(msg any) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ierrors.ErrServerShutdown
	}
	s.mu.Unlock()

	done := make(chan error, 1)

	go func() {
		done <- s.ss.SendMsg(msg)
	}()

	select {
	case <-s.ctx.Done():
		return s.ctx.Err()
	case err := <-done:
		return err
	}
}

// Close marks the stream as closed.
// Safe to call multiple times.
func (s *Stream) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
}
