package execution

import (
	"context"
	"time"

	"github.com/abhipray-cpu/grip/core"
)

// ApplyDeadlinePolicy decides how deadlines behave around admission.
func ApplyDeadlinePolicy(
	ctx context.Context,
	policy core.DeadlinePolicy,
) (admissionCtx context.Context, postAdmissionDeadline time.Time) {

	deadline, hasDeadline := ctx.Deadline()

	switch policy {

	case core.DeadlineBeforeAdmission:
		// Deadline applies to admission + execution
		return ctx, time.Time{}

	case core.DeadlineAfterAdmission:
		// Deadline applies only after admission
		if !hasDeadline {
			return ctx, time.Time{}
		}
		return stripDeadline(ctx), deadline

	case core.DeadlineIgnoreAfterAdmission:
		// Deadline is completely ignored after admission
		return stripDeadline(ctx), time.Time{}

	default:
		return ctx, time.Time{}
	}
}

// ReapplyDeadline reapplies deadline after admission.
func ReapplyDeadline(
	ctx context.Context,
	deadline time.Time,
) (context.Context, context.CancelFunc) {
	if deadline.IsZero() {
		return ctx, func() {}
	}
	return context.WithDeadline(ctx, deadline)
}

// stripDeadline removes deadline but preserves values AND cancellation.
func stripDeadline(ctx context.Context) context.Context {
	// Create a background context preserving values
	base := &valuePreservingCtx{
		parent: context.Background(),
		source: ctx,
	}

	// Create a cancellable context
	newCtx, cancel := context.WithCancel(base)

	// Propagate ONLY manual cancellation, not deadline
	go func() {
		select {
		case <-ctx.Done():
			// Only propagate if NOT deadline
			if ctx.Err() == context.Canceled {
				cancel()
			}
		case <-newCtx.Done():
		}
	}()

	return newCtx
}

type valuePreservingCtx struct {
	parent context.Context
	source context.Context
}

func (v *valuePreservingCtx) Deadline() (time.Time, bool) {
	return time.Time{}, false
}

func (v *valuePreservingCtx) Done() <-chan struct{} {
	return v.parent.Done()
}

func (v *valuePreservingCtx) Err() error {
	return v.parent.Err()
}

func (v *valuePreservingCtx) Value(key any) any {
	if val := v.source.Value(key); val != nil {
		return val
	}
	return v.parent.Value(key)
}

func timeFromContext(ctx context.Context) time.Time {
	d, _ := ctx.Deadline()
	return d
}
