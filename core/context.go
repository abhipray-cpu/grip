package core

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// ============================
// Cancellation Precedence
// ============================

// CancellationSource represents why an execution was cancelled.
type CancellationSource int32

const (
	SourceUnknown CancellationSource = iota
	SourceClientCancel
	SourceServerShutdown
	SourceDeadlineExceeded
	SourceAdmissionRejected
	SourceInternalError
)

// ============================
// Context Metadata
// ============================

type contextKey struct{}

type contextMeta struct {
	source atomic.Int32
}

// ============================
// Public API
// ============================

// DeriveExecutionContext creates the canonical execution context
// used by all executors.
//
// IMPORTANT CONTRACT:
// - NO deadline logic here
// - NO timeout logic here
// - ONLY cancellation propagation + attribution
//
// Precedence:
// 1. Server shutdown
// 2. Parent cancellation (client or parent-deadline)
//
// Deadline attribution is handled OUTSIDE this function.
func DeriveExecutionContext(
	parent context.Context,
	shutdown <-chan struct{},
	deadline time.Time,
) (context.Context, context.CancelFunc) {

	meta := &contextMeta{}
	meta.source.Store(int32(SourceUnknown))

	// Base context with metadata
	ctx := context.WithValue(context.Background(), contextKey{}, meta)
	ctx, cancel := context.WithCancel(ctx)

	// Apply deadline if provided
	if !deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, deadline)
	}

	// Server shutdown (highest precedence)
	go func() {
		select {
		case <-shutdown:
			setCancelSource(meta, SourceServerShutdown)
			cancel()
		case <-ctx.Done():
		}
	}()

	// Parent cancellation (client or parent deadline)
	go func() {
		select {
		case <-parent.Done():
			if errors.Is(parent.Err(), context.DeadlineExceeded) {
				setCancelSource(meta, SourceDeadlineExceeded)
			} else {
				setCancelSource(meta, SourceClientCancel)
			}
			cancel()
		case <-ctx.Done():
		}
	}()

	// 🔴 MISSING PIECE — derived deadline
	go func() {
		<-ctx.Done()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			setCancelSource(meta, SourceDeadlineExceeded)
		}
	}()

	return ctx, cancel
}

// ============================
// Observation API
// ============================

// CancellationSourceOf returns the reason execution was cancelled.
func CancellationSourceOf(ctx context.Context) CancellationSource {
	meta, ok := ctx.Value(contextKey{}).(*contextMeta)
	if !ok || meta == nil {
		return SourceUnknown
	}
	return CancellationSource(meta.source.Load())
}

// ============================
// Internal helpers
// ============================

func setCancelSource(meta *contextMeta, source CancellationSource) {
	meta.source.CompareAndSwap(
		int32(SourceUnknown),
		int32(source),
	)
}
