package supervisor

import (
	"context"
)

// Hooks are strictly best-effort signals.
// Supervisor correctness MUST NOT depend on hooks.

type Hooks struct {
	// Called exactly once when execution starts
	OnStart func(ctx context.Context)

	// Called exactly once when execution completes successfully
	OnSuccess func(ctx context.Context)

	// Called exactly once when execution fails
	OnFailure func(ctx context.Context, failure FailureKind)

	// Called when supervisor decides to retry execution
	OnRetry func(ctx context.Context, attempt int)

	// Called when supervisor permanently gives up
	OnGiveUp func(ctx context.Context, failure FailureKind)
}

func (h Hooks) start(ctx context.Context) {
	if h.OnStart != nil {
		safeCall(func() { h.OnStart(ctx) })
	}
}

func (h Hooks) success(ctx context.Context) {
	if h.OnSuccess != nil {
		safeCall(func() { h.OnSuccess(ctx) })
	}
}

func (h Hooks) failure(ctx context.Context, f FailureKind) {
	if h.OnFailure != nil {
		safeCall(func() { h.OnFailure(ctx, f) })
	}
}

func (h Hooks) retry(ctx context.Context, attempt int) {
	if h.OnRetry != nil {
		safeCall(func() { h.OnRetry(ctx, attempt) })
	}
}

func (h Hooks) giveUp(ctx context.Context, f FailureKind) {
	if h.OnGiveUp != nil {
		safeCall(func() { h.OnGiveUp(ctx, f) })
	}
}

// Safety wrapper
func safeCall(fn func()) {
	defer func() {
		_ = recover() // Hooks must never crash supervisor
	}()
	fn()
}
