package unarytest

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
	"github.com/abhipray-cpu/grip/unary"
)

/*
===========================================================
 Helpers
===========================================================
*/

func assertNoPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic escaped: %v", r)
		}
	}()
	fn()
}

func assertPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic, got none")
		}
	}()
	fn()
}

func executionStub(ctx context.Context) core.Execution {
	return core.Execution{Ctx: ctx}
}

/*
===========================================================
 Metrics – panic safety & binding
===========================================================
*/

type panicSink struct{}

func (panicSink) SupervisorStart(context.Context)                           { panic("boom") }
func (panicSink) SupervisorSuccess(context.Context)                         { panic("boom") }
func (panicSink) SupervisorFailure(context.Context, supervisor.FailureKind) { panic("boom") }
func (panicSink) SupervisorRetry(context.Context, int)                      { panic("boom") }
func (panicSink) SupervisorGiveUp(context.Context, supervisor.FailureKind)  { panic("boom") }

func TestMetrics_PanicSafety(t *testing.T) {
	hooks := metrics.BindSupervisorHooks(panicSink{})
	ctx := context.Background()

	assertNoPanic(t, func() { hooks.OnStart(ctx) })
	assertNoPanic(t, func() { hooks.OnSuccess(ctx) })
	assertNoPanic(t, func() { hooks.OnFailure(ctx, supervisor.FailureErr) })
	assertNoPanic(t, func() { hooks.OnRetry(ctx, 1) })
	assertNoPanic(t, func() { hooks.OnGiveUp(ctx, supervisor.FailureErr) })
}

func TestMetrics_NoopDoesNotPanic(t *testing.T) {
	hooks := metrics.BindSupervisorHooks(metrics.Noop())
	ctx := context.Background()

	assertNoPanic(t, func() { hooks.OnStart(ctx) })
	assertNoPanic(t, func() { hooks.OnSuccess(ctx) })
	assertNoPanic(t, func() { hooks.OnFailure(ctx, supervisor.FailureErr) })
}

/*
===========================================================
 Options – defaults & validation via constructor
===========================================================
*/

func TestDefaultOptions_NewDoesNotPanic(t *testing.T) {
	assertNoPanic(t, func() {
		_ = unary.New()
	})
}

func TestOptions_InvalidConfigurations_Panic(t *testing.T) {
	tests := []struct {
		name string
		opts []unary.Option
	}{
		{
			name: "nil shutdown",
			opts: []unary.Option{
				unary.WithShutdown(nil),
			},
		},
		{
			name: "nil admission limiter",
			opts: []unary.Option{
				unary.WithAdmissionLimiter(nil),
			},
		},
		{
			name: "nil metrics sink",
			opts: []unary.Option{
				unary.WithMetricsSink(nil),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertPanic(t, func() {
				_ = unary.New(tt.opts...)
			})
		})
	}
}

/*
===========================================================
 Unary – construction & Execute()
===========================================================
*/

func TestUnary_New(t *testing.T) {
	u := unary.New()
	if u == nil {
		t.Fatal("Unary must not be nil")
	}
}

func TestUnary_Execute_TableDriven(t *testing.T) {
	tests := []struct {
		name      string
		ctx       context.Context
		fn        func(context.Context) error
		expectErr bool
	}{
		{
			name: "success",
			ctx:  context.Background(),
			fn: func(ctx context.Context) error {
				return nil
			},
		},
		{
			name: "handler error",
			ctx:  context.Background(),
			fn: func(ctx context.Context) error {
				return errors.New("fail")
			},
			expectErr: true,
		},
		{
			name: "panic",
			ctx:  context.Background(),
			fn: func(ctx context.Context) error {
				panic("boom")
			},
			expectErr: true,
		},
		{
			name: "context canceled",
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			}(),
			fn: func(context.Context) error {
				t.Fatal("fn must not be called")
				return nil
			},
			expectErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := unary.New(unary.WithAdmissionLimiter(admission.NewLimiter(1)))
			err := u.Execute(tt.ctx, executionStub(tt.ctx), tt.fn)

			if tt.expectErr && err == nil {
				t.Fatal("expected error")
			}
			if !tt.expectErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

/*
===========================================================
 Unary gRPC Interceptor
===========================================================
*/

func TestUnaryInterceptor_TableDriven(t *testing.T) {
	tests := []struct {
		name        string
		ctx         context.Context
		handlerErr  error
		expectError bool
	}{
		{
			name: "success",
			ctx:  context.Background(),
		},
		{
			name:        "handler error",
			ctx:         context.Background(),
			handlerErr:  errors.New("fail"),
			expectError: true,
		},
		{
			name: "context canceled",
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			}(),
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := unary.New()
			interceptor := u.UnaryServerInterceptor()

			_, err := interceptor(
				tt.ctx,
				"req",
				&grpc.UnaryServerInfo{FullMethod: "/test.Service/Call"},
				func(ctx context.Context, req any) (any, error) {
					return "ok", tt.handlerErr
				},
			)

			if tt.expectError && err == nil {
				t.Fatal("expected error")
			}
			if !tt.expectError && err != nil {
				st, _ := status.FromError(err)
				t.Fatalf("unexpected error: %v", st.Message())
			}
		})
	}
}
