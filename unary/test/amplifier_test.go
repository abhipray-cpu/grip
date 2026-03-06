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
 Amplifier Handler
===========================================================
*/

type ampHandler struct {
	calls int32

	failCount int32
	panic     bool
	delay     time.Duration
}

func (h *ampHandler) Handle(ctx context.Context, _ any) (any, error) {
	atomic.AddInt32(&h.calls, 1)

	if h.delay > 0 {
		select {
		case <-time.After(h.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if h.panic {
		panic("boom")
	}

	if atomic.AddInt32(&h.failCount, -1) >= 0 {
		return nil, errors.New("fail")
	}

	return "ok", nil
}

/*
===========================================================
 Amplifier Tests (Interceptor semantics)
===========================================================
*/

func TestUnary_Amplifier(t *testing.T) {
	tests := []struct {
		name string

		limiterCap int
		retries    int
		retryOnErr bool

		failCount int32
		panic     bool
		delay     time.Duration

		cancelCtx bool
		shutdown  bool

		wantCode  codes.Code
		wantCalls int32
	}{
		{
			name:       "single_success",
			limiterCap: 1,
			wantCode:   codes.OK,
			wantCalls:  1,
		},
		{
			name:       "single_error_no_retry",
			limiterCap: 1,
			failCount:  1,
			wantCode:   codes.Unknown,
			wantCalls:  1,
		},
		{
			name:       "single_panic_no_retry",
			limiterCap: 1,
			panic:      true,
			wantCode:   codes.Unknown,
			wantCalls:  1,
		},
		{
			name:       "retry_then_success",
			limiterCap: 1,
			retries:    1,
			retryOnErr: true,
			failCount:  1,
			wantCode:   codes.OK,
			wantCalls:  2,
		},
		{
			name:       "retry_exhausted",
			limiterCap: 1,
			retries:    3,
			retryOnErr: true,
			failCount:  10,
			wantCode:   codes.Unknown,
			wantCalls:  4,
		},
		{
			name:       "context_canceled",
			limiterCap: 1,
			cancelCtx:  true,
			wantCode:   codes.Canceled,
			wantCalls:  0,
		},
		{
			name:       "shutdown_during_execution",
			limiterCap: 1,
			retries:    3,
			retryOnErr: true,
			failCount:  10,
			delay:      50 * time.Millisecond,
			shutdown:   true,
			wantCode:   codes.Canceled,
			wantCalls:  1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			if tt.cancelCtx {
				c, cancel := context.WithCancel(ctx)
				cancel()
				ctx = c
			}

			sd := lifecycle.NewShutdown()

			u := unary.New(
				unary.WithAdmissionLimiter(admission.NewLimiter(tt.limiterCap)),
				unary.WithSupervisorPolicy(supervisor.SupervisorPolicy{
					Retry: supervisor.RetryPolicy{
						MaxRetries:   tt.retries,
						RetryOnError: tt.retryOnErr,
					},
				}),
				unary.WithShutdown(sd),
			)

			h := &ampHandler{
				failCount: tt.failCount,
				panic:     tt.panic,
				delay:     tt.delay,
			}

			if tt.shutdown {
				go func() {
					time.Sleep(15 * time.Millisecond)
					sd.BeginShutdown()
				}()
			}

			interceptor := u.UnaryServerInterceptor()

			_, err := interceptor(
				ctx,
				"req",
				&grpc.UnaryServerInfo{FullMethod: "/test.Service/Call"},
				func(ctx context.Context, req any) (any, error) {
					return h.Handle(ctx, req)
				},
			)

			st, _ := status.FromError(err)
			if st.Code() != tt.wantCode {
				t.Fatalf("expected code %v, got %v", tt.wantCode, st.Code())
			}

			if got := atomic.LoadInt32(&h.calls); got != tt.wantCalls {
				t.Fatalf("expected %d calls, got %d", tt.wantCalls, got)
			}
		})
	}
}
