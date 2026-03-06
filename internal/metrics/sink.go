package metrics

import (
	"context"

	"github.com/abhipray-cpu/grip/supervisor"
)

/*
=================================================

	Sink

=================================================

Rules:
- Best-effort only
- Must never block
- Must never panic
- Supervisor correctness MUST NOT depend on Sink
*/

type Sink interface {
	SupervisorStart(ctx context.Context)
	SupervisorSuccess(ctx context.Context)
	SupervisorFailure(ctx context.Context, kind supervisor.FailureKind)
	SupervisorRetry(ctx context.Context, attempt int)
	SupervisorGiveUp(ctx context.Context, kind supervisor.FailureKind)
}

func safe(fn func()) {
	defer func() {
		_ = recover()
	}()
	fn()
}

func BindSupervisorHooks(s Sink) supervisor.Hooks {
	if s == nil {
		s = Noop()
	}

	return supervisor.Hooks{
		OnStart: func(ctx context.Context) {
			safe(func() { s.SupervisorStart(ctx) })
		},
		OnSuccess: func(ctx context.Context) {
			safe(func() { s.SupervisorSuccess(ctx) })
		},
		OnFailure: func(ctx context.Context, k supervisor.FailureKind) {
			safe(func() { s.SupervisorFailure(ctx, k) })
		},
		OnRetry: func(ctx context.Context, a int) {
			safe(func() { s.SupervisorRetry(ctx, a) })
		},
		OnGiveUp: func(ctx context.Context, k supervisor.FailureKind) {
			safe(func() { s.SupervisorGiveUp(ctx, k) })
		},
	}
}
