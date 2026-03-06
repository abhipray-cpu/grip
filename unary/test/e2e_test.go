package unarytest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/supervisor"
	"github.com/abhipray-cpu/grip/unary"
)

/*
===========================================================
 Fake handler
===========================================================
*/

type fakeHandler struct {
	err   error
	panic bool
	delay time.Duration
	calls int32
}

func (f *fakeHandler) Handle(ctx context.Context, req any) (any, error) {
	atomic.AddInt32(&f.calls, 1)

	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if f.panic {
		panic("boom")
	}

	if f.err != nil {
		return nil, f.err
	}

	return "ok", nil
}

/*
===========================================================
 Helper
===========================================================
*/

func runUnary(u *unary.Unary, ctx context.Context, h *fakeHandler) error {
	interceptor := u.UnaryServerInterceptor()

	_, err := interceptor(
		ctx,
		"req",
		&grpc.UnaryServerInfo{FullMethod: "/test.Service/Call"},
		h.Handle,
	)

	return err
}

/*
===========================================================
 E2E Tests
===========================================================
*/

func TestUnary_E2E(t *testing.T) {
	tests := []struct {
		name string

		opts func() *unary.Unary
		ctx  func() context.Context
		h    *fakeHandler

		wantCode  codes.Code
		wantCalls int32
	}{
		// ----------------------------
		// Happy path
		// ----------------------------
		{
			name: "success",
			opts: func() *unary.Unary {
				return unary.New(
					unary.WithAdmissionLimiter(admission.NewLimiter(1)),
				)
			},
			ctx:       func() context.Context { return context.Background() },
			h:         &fakeHandler{},
			wantCode:  codes.OK,
			wantCalls: 1,
		},

		// ----------------------------
		// Admission (soft allow by default)
		// capacity = 0 still executes
		// ----------------------------
		{
			name: "limiter_zero_soft_allow",
			opts: func() *unary.Unary {
				return unary.New(
					unary.WithAdmissionLimiter(admission.NewLimiter(0)),
				)
			},
			ctx:       func() context.Context { return context.Background() },
			h:         &fakeHandler{},
			wantCode:  codes.OK,
			wantCalls: 1,
		},

		// ----------------------------
		// Handler errors
		// ----------------------------
		{
			name: "handler error",
			opts: func() *unary.Unary {
				return unary.New(
					unary.WithAdmissionLimiter(admission.NewLimiter(1)),
				)
			},
			ctx:       func() context.Context { return context.Background() },
			h:         &fakeHandler{err: errors.New("fail")},
			wantCode:  codes.Unknown,
			wantCalls: 1,
		},
		{
			name: "handler panic",
			opts: func() *unary.Unary {
				return unary.New(
					unary.WithAdmissionLimiter(admission.NewLimiter(1)),
				)
			},
			ctx:       func() context.Context { return context.Background() },
			h:         &fakeHandler{panic: true},
			wantCode:  codes.Unknown,
			wantCalls: 1,
		},

		// ----------------------------
		// Context
		// ----------------------------
		{
			name: "context canceled before execution",
			opts: func() *unary.Unary {
				return unary.New(
					unary.WithAdmissionLimiter(admission.NewLimiter(1)),
				)
			},
			ctx: func() context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx
			},
			h:         &fakeHandler{},
			wantCode:  codes.Canceled,
			wantCalls: 0,
		},

		// ----------------------------
		// Supervisor retry
		// ----------------------------
		{
			name: "retry on error exhausted",
			opts: func() *unary.Unary {
				return unary.New(
					unary.WithAdmissionLimiter(admission.NewLimiter(1)),
					unary.WithSupervisorPolicy(supervisor.SupervisorPolicy{
						Retry: supervisor.RetryPolicy{
							MaxRetries:   2,
							RetryOnError: true,
						},
					}),
				)
			},
			ctx:       func() context.Context { return context.Background() },
			h:         &fakeHandler{err: errors.New("retry")},
			wantCode:  codes.Unknown,
			wantCalls: 3,
		},

		// ----------------------------
		// Lifecycle shutdown
		// ----------------------------
		{
			name: "shutdown during execution",
			opts: func() *unary.Unary {
				s := lifecycle.NewShutdown()
				u := unary.New(
					unary.WithAdmissionLimiter(admission.NewLimiter(1)),
					unary.WithShutdown(s),
				)

				go func() {
					time.Sleep(20 * time.Millisecond)
					s.BeginShutdown()
				}()

				return u
			},
			ctx: func() context.Context { return context.Background() },
			h: &fakeHandler{
				delay: 200 * time.Millisecond,
			},
			wantCode:  codes.Canceled,
			wantCalls: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			u := tt.opts()
			ctx := tt.ctx()

			err := runUnary(u, ctx, tt.h)

			st, _ := status.FromError(err)
			if st.Code() != tt.wantCode {
				t.Fatalf("expected code %v, got %v", tt.wantCode, st.Code())
			}

			if got := atomic.LoadInt32(&tt.h.calls); got != tt.wantCalls {
				t.Fatalf("expected %d calls, got %d", tt.wantCalls, got)
			}
		})
	}
}
