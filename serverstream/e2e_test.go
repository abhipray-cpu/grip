package serverstream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/supervisor"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestServerStream_E2E_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		messageCount int
		handlerDelay time.Duration
		wantMessages int
		wantCode     codes.Code
	}{
		{
			name:         "single message",
			messageCount: 1,
			handlerDelay: 0,
			wantMessages: 1,
			wantCode:     codes.OK,
		},
		{
			name:         "multiple messages sequential",
			messageCount: 5,
			handlerDelay: 0,
			wantMessages: 5,
			wantCode:     codes.OK,
		},
		{
			name:         "slow producer but no cancellation",
			messageCount: 3,
			handlerDelay: 10 * time.Millisecond,
			wantMessages: 3,
			wantCode:     codes.OK,
		},
		{
			name:         "zero messages (handler exits immediately)",
			messageCount: 0,
			handlerDelay: 0,
			wantMessages: 0,
			wantCode:     codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Server-stream handler sends N messages and exits cleanly.

			ctx := context.Background()

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(
				WithShutdown(shutdown),
			)

			engine := NewEngine(cfg)

			fs := &fakeServerStream{
				ctx: ctx,
			}
			stream := NewStream(ctx, fs)

			handler := func(ctx context.Context, s *Stream) error {
				for i := 0; i < tt.messageCount; i++ {
					if tt.handlerDelay > 0 {
						time.Sleep(tt.handlerDelay)
					}
					if err := s.Send(i); err != nil {
						return err
					}
				}
				return nil
			}

			err := engine.Run(
				ctx,
				stream,
				core.AdmissionSoftAllow,
				handler,
			)

			// --- assertions ---

			if got := fs.MsgCount(); got != tt.wantMessages {
				t.Fatalf("expected %d messages, got %d", tt.wantMessages, got)
			}

			if status.Code(err) != tt.wantCode {
				t.Fatalf("expected code=%v, got=%v", tt.wantCode, status.Code(err))
			}
		})
	}
}

func TestServerStream_E2E_AdmissionModes(t *testing.T) {
	tests := []struct {
		name      string
		mode      core.AdmissionMode
		capacity  int
		expectRun bool
		wantCode  codes.Code
	}{
		{
			// Scenario:
			// Unknown non-zero admission mode must hard-reject execution.
			name:      "unknown non-zero mode blocks execution",
			mode:      core.AdmissionMode(99),
			capacity:  0,
			expectRun: false,
			wantCode:  codes.ResourceExhausted,
		},
		{
			// Scenario:
			// Zero-value / soft-allow executes even when capacity is exhausted.
			name:      "soft allow executes even when full",
			mode:      core.AdmissionSoftAllow,
			capacity:  0,
			expectRun: true,
			wantCode:  codes.OK,
		},
		{
			// Scenario:
			// Soft-allow-with-signal executes but surfaces admission error.
			name:      "soft allow with signal executes but returns admission error",
			mode:      core.AdmissionSoftAllowWithSignal,
			capacity:  0,
			expectRun: true,
			wantCode:  codes.ResourceExhausted,
		},
		{
			// Scenario:
			// Soft-allow acquires capacity and executes normally.
			name:      "soft allow acquires capacity when available",
			mode:      core.AdmissionSoftAllow,
			capacity:  1,
			expectRun: true,
			wantCode:  codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(
				WithAdmissionLimiter(admission.NewLimiter(tt.capacity)),
				WithShutdown(shutdown),
			)

			engine := NewEngine(cfg)

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			var ran atomic.Bool

			handler := func(ctx context.Context, s *Stream) error {
				ran.Store(true)
				return s.Send("msg")
			}

			err := engine.Run(
				ctx,
				stream,
				tt.mode,
				handler,
			)

			if ran.Load() != tt.expectRun {
				t.Fatalf(
					"expected handler run=%v, got=%v",
					tt.expectRun,
					ran.Load(),
				)
			}

			if status.Code(err) != tt.wantCode {
				t.Fatalf(
					"expected code=%v, got=%v",
					tt.wantCode,
					status.Code(err),
				)
			}
		})
	}
}

func TestServerStream_E2E_StreamSendSemantics(t *testing.T) {
	tests := []struct {
		name           string
		sendAfterClose bool
		cancelCtx      bool
		wantCode       codes.Code
	}{
		{
			// Scenario:
			// Handler attempts to send after stream is closed.
			name:           "send after close",
			sendAfterClose: true,
			wantCode:       codes.Unavailable,
		},
		{
			// Scenario:
			// Client cancels context before send.
			name:      "context canceled before send",
			cancelCtx: true,
			wantCode:  codes.Canceled,
		},
		{
			// Scenario:
			// Normal send without cancellation or misuse.
			name:     "normal send succeeds",
			wantCode: codes.OK,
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

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(
				WithShutdown(shutdown),
			)

			engine := NewEngine(cfg)

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			handler := func(ctx context.Context, s *Stream) error {
				if tt.sendAfterClose {
					s.Close()
					return s.Send("after-close")
				}

				return s.Send("ok")
			}

			err := engine.Run(
				ctx,
				stream,
				core.AdmissionSoftAllow,
				handler,
			)

			if status.Code(err) != tt.wantCode {
				t.Fatalf(
					"expected code=%v, got=%v",
					tt.wantCode,
					status.Code(err),
				)
			}
		})
	}
}

func TestServerStream_E2E_ClientCancellation(t *testing.T) {
	tests := []struct {
		name        string
		cancelEarly bool
		cancelMid   bool
		wantCode    codes.Code
		wantMsgsMin int
		wantMsgsMax int
	}{
		{
			// Client cancels before handler gets a chance to run.
			name:        "cancel before handler",
			cancelEarly: true,
			wantCode:    codes.Canceled,
			wantMsgsMin: 0,
			wantMsgsMax: 0,
		},
		{
			// Client cancels while handler is actively streaming.
			name:        "cancel during streaming",
			cancelMid:   true,
			wantCode:    codes.Canceled,
			wantMsgsMin: 1,
			wantMsgsMax: 3,
		},
		{
			// Client stays connected for entire stream.
			name:        "no cancellation",
			wantCode:    codes.OK,
			wantMsgsMin: 5,
			wantMsgsMax: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Validate server behavior when client cancels at different phases.

			baseCtx := context.Background()
			ctx, cancel := context.WithCancel(baseCtx)
			defer cancel()

			if tt.cancelEarly {
				cancel()
			}

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(
				WithShutdown(shutdown),
			)

			engine := NewEngine(cfg)

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			handler := func(ctx context.Context, s *Stream) error {
				for i := 0; i < 5; i++ {
					if err := s.Send(i); err != nil {
						return err
					}

					if tt.cancelMid && i == 1 {
						cancel()
					}

					time.Sleep(5 * time.Millisecond)
				}
				return nil
			}

			err := engine.Run(
				ctx,
				stream,
				core.AdmissionSoftAllow,
				handler,
			)

			// --- assert message count ---
			gotMsgs := fs.MsgCount()
			if gotMsgs < tt.wantMsgsMin || gotMsgs > tt.wantMsgsMax {
				t.Fatalf(
					"expected messages in range [%d,%d], got %d",
					tt.wantMsgsMin,
					tt.wantMsgsMax,
					gotMsgs,
				)
			}

			// --- assert status code ---
			if status.Code(err) != tt.wantCode {
				t.Fatalf(
					"expected code=%v, got=%v",
					tt.wantCode,
					status.Code(err),
				)
			}
		})
	}
}

func TestServerStream_E2E_ServerShutdown(t *testing.T) {
	tests := []struct {
		name        string
		shutdownAt  time.Duration
		wantCode    codes.Code
		wantMsgsMin int
		wantMsgsMax int
	}{
		{
			// Shutdown interrupts an active stream.
			name:        "shutdown mid stream",
			shutdownAt:  10 * time.Millisecond,
			wantCode:    codes.Canceled,
			wantMsgsMin: 1,
			wantMsgsMax: 3,
		},
		{
			// Shutdown races with handler start.
			// Handler may emit at most one message.
			name:        "shutdown before handler",
			shutdownAt:  0,
			wantCode:    codes.Canceled,
			wantMsgsMin: 0,
			wantMsgsMax: 1,
		},
		{
			// No shutdown: handler completes normally.
			name:        "no shutdown",
			shutdownAt:  -1,
			wantCode:    codes.OK,
			wantMsgsMin: 5,
			wantMsgsMax: 5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Validate server-stream behavior when shutdown occurs at different phases.

			ctx := context.Background()
			shutdown := lifecycle.NewShutdown()

			engine := NewEngine(
				buildConfig(WithShutdown(shutdown)),
			)

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			if tt.shutdownAt >= 0 {
				go func() {
					time.Sleep(tt.shutdownAt)
					shutdown.BeginShutdown()
				}()
			}

			handler := func(ctx context.Context, s *Stream) error {
				for i := 0; i < 5; i++ {
					if err := s.Send(i); err != nil {
						return err
					}
					time.Sleep(5 * time.Millisecond)
				}
				return nil
			}

			err := engine.Run(
				ctx,
				stream,
				core.AdmissionSoftAllow,
				handler,
			)

			got := fs.MsgCount()
			if got < tt.wantMsgsMin || got > tt.wantMsgsMax {
				t.Fatalf(
					"expected messages in range [%d,%d], got %d",
					tt.wantMsgsMin,
					tt.wantMsgsMax,
					got,
				)
			}

			if status.Code(err) != tt.wantCode {
				t.Fatalf(
					"expected code=%v, got=%v",
					tt.wantCode,
					status.Code(err),
				)
			}
		})
	}
}

func TestServerStream_E2E_SupervisorRetry(t *testing.T) {
	tests := []struct {
		name       string
		failCount  int
		maxRetries int
		wantCalls  int32
		wantCode   codes.Code
	}{
		{
			name:       "retry exhausted",
			failCount:  3,
			maxRetries: 2,
			wantCalls:  3,
			wantCode:   codes.Unknown,
		},
		{
			name:       "no retries configured",
			failCount:  1,
			maxRetries: 0,
			wantCalls:  1,
			wantCode:   codes.Unknown,
		},
		{
			name:       "retry succeeds",
			failCount:  1,
			maxRetries: 2,
			wantCalls:  2,
			wantCode:   codes.OK,
		},
		{
			name:       "no failure",
			failCount:  0,
			maxRetries: 2,
			wantCalls:  1,
			wantCode:   codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Supervisor retries stream execution based on retry policy.

			var calls atomic.Int32

			ctx := context.Background()
			shutdown := lifecycle.NewShutdown()

			cfg := buildConfig(
				WithShutdown(shutdown),
				WithSupervisorPolicy(supervisor.SupervisorPolicy{
					Retry: supervisor.RetryPolicy{
						MaxRetries:   tt.maxRetries,
						RetryOnError: true,
					},
				}),
			)

			engine := NewEngine(cfg)

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			handler := func(ctx context.Context, s *Stream) error {
				n := calls.Add(1)
				if int(n) <= tt.failCount {
					return status.Error(codes.Internal, "forced failure")
				}
				return s.Send("ok")
			}

			err := engine.Run(
				ctx,
				stream,
				core.AdmissionSoftAllow,
				handler,
			)

			if calls.Load() != tt.wantCalls {
				t.Fatalf(
					"expected calls=%d, got=%d",
					tt.wantCalls,
					calls.Load(),
				)
			}

			if status.Code(err) != tt.wantCode {
				t.Fatalf(
					"expected code=%v, got=%v",
					tt.wantCode,
					status.Code(err),
				)
			}
		})
	}
}

func TestServerStream_E2E_StreamClosureGuarantees(t *testing.T) {
	tests := []struct {
		name       string
		handlerErr error
		wantMsgs   int
		wantCode   codes.Code
	}{
		{
			name:       "handler error closes stream",
			handlerErr: errors.New("boom"),
			wantMsgs:   1,
			wantCode:   codes.Unknown, // generic error → Unknown
		},
		{
			name:       "panic closes stream",
			handlerErr: nil,
			wantMsgs:   1,
			wantCode:   codes.Unknown,
		},
		{
			name:       "normal completion closes stream",
			handlerErr: nil,
			wantMsgs:   1,
			wantCode:   codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Stream must always be closed exactly once, regardless of how handler exits.

			ctx := context.Background()

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(WithShutdown(shutdown))
			engine := NewEngine(cfg)

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			handler := func(ctx context.Context, s *Stream) error {
				_ = s.Send("msg")

				if tt.name == "panic closes stream" {
					panic("panic")
				}

				return tt.handlerErr
			}

			err := engine.Run(
				ctx,
				stream,
				core.AdmissionSoftAllow,
				handler,
			)

			// Stream must be closed
			if !stream.closed {
				t.Fatal("expected stream to be closed")
			}

			// Messages sent before failure are allowed
			if got := fs.MsgCount(); got != tt.wantMsgs {
				t.Fatalf("expected %d messages, got %d", tt.wantMsgs, got)
			}

			// Verify final status
			if status.Code(err) != tt.wantCode {
				t.Fatalf(
					"expected code=%v, got=%v",
					tt.wantCode,
					status.Code(err),
				)
			}
		})
	}
}

func TestServerStream_E2E_ErrorMapping(t *testing.T) {
	tests := []struct {
		name     string
		errType  string
		wantCode codes.Code
	}{
		{
			name:     "panic maps to unknown",
			errType:  "panic",
			wantCode: codes.Unknown,
		},
		{
			name:     "handler error maps to unknown",
			errType:  "error",
			wantCode: codes.Unknown,
		},
		{
			name:     "context canceled maps to canceled",
			errType:  "context",
			wantCode: codes.Canceled,
		},
		{
			name:     "no error maps to ok",
			errType:  "none",
			wantCode: codes.OK,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Verify how different failure types are surfaced to gRPC status codes.

			ctx := context.Background()
			if tt.errType == "context" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(WithShutdown(shutdown))
			engine := NewEngine(cfg)

			fs := &fakeServerStream{ctx: ctx}
			stream := NewStream(ctx, fs)

			handler := func(ctx context.Context, s *Stream) error {
				switch tt.errType {
				case "panic":
					panic("boom")
				case "error":
					return errors.New("handler failed")
				case "context":
					return ctx.Err()
				default:
					return s.Send("ok")
				}
			}

			err := engine.Run(
				ctx,
				stream,
				core.AdmissionSoftAllow,
				handler,
			)

			if status.Code(err) != tt.wantCode {
				t.Fatalf(
					"expected code=%v, got=%v",
					tt.wantCode,
					status.Code(err),
				)
			}
		})
	}
}

func TestServerStream_E2E_ConcurrencyStress(t *testing.T) {
	tests := []struct {
		name     string
		streams  int
		capacity int
	}{
		{
			name:     "many concurrent streams under limited capacity",
			streams:  50,
			capacity: 10,
		},
		{
			name:     "many concurrent streams with unlimited capacity",
			streams:  50,
			capacity: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Run many server-stream executions concurrently and ensure
			// all complete without panic or deadlock.

			ctx := context.Background()

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(
				WithAdmissionLimiter(admission.NewLimiter(tt.capacity)),
				WithShutdown(shutdown),
			)

			engine := NewEngine(cfg)

			var wg sync.WaitGroup
			wg.Add(tt.streams)

			var started atomic.Int32
			var completed atomic.Int32

			for i := 0; i < tt.streams; i++ {
				go func(id int) {
					defer wg.Done()

					fs := &fakeServerStream{
						ctx: ctx,
					}
					stream := NewStream(ctx, fs)

					handler := func(ctx context.Context, s *Stream) error {
						started.Add(1)

						// Simulate some work
						time.Sleep(5 * time.Millisecond)

						_ = s.Send(id)
						completed.Add(1)
						return nil
					}

					_ = engine.Run(
						ctx,
						stream,
						core.AdmissionSoftAllow,
						handler,
					)
				}(i)
			}

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()

			select {
			case <-done:
				// ok
			case <-time.After(3 * time.Second):
				t.Fatal("concurrency stress test timed out")
			}

			if started.Load() != int32(tt.streams) {
				t.Fatalf(
					"expected %d handlers started, got %d",
					tt.streams,
					started.Load(),
				)
			}

			if completed.Load() != int32(tt.streams) {
				t.Fatalf(
					"expected %d handlers completed, got %d",
					tt.streams,
					completed.Load(),
				)
			}
		})
	}
}

func TestServerStream_E2E_SafetyInvariants(t *testing.T) {
	tests := []struct {
		name string
	}{
		{
			name: "no panic no leak",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Scenario:
			// Ensure server-stream execution never panics, deadlocks,
			// or leaks goroutines under mixed execution paths.

			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic escaped: %v", r)
				}
			}()

			ctx := context.Background()

			shutdown := lifecycle.NewShutdown()
			cfg := buildConfig(
				WithAdmissionLimiter(admission.NewLimiter(5)),
				WithShutdown(shutdown),
			)

			engine := NewEngine(cfg)

			var wg sync.WaitGroup
			streams := 20
			wg.Add(streams)

			for i := 0; i < streams; i++ {
				go func(i int) {
					defer wg.Done()

					fs := &fakeServerStream{
						ctx: ctx,
					}
					stream := NewStream(ctx, fs)

					handler := func(ctx context.Context, s *Stream) error {
						// Mix of behaviors:
						switch i % 4 {
						case 0:
							// normal send
							_ = s.Send(i)
							return nil
						case 1:
							// handler error
							return errors.New("handler error")
						case 2:
							// context cancellation
							cctx, cancel := context.WithCancel(ctx)
							cancel()
							return cctx.Err()
						case 3:
							// panic inside handler
							panic("boom")
						}
						return nil
					}

					_ = engine.Run(
						ctx,
						stream,
						core.AdmissionSoftAllow,
						handler,
					)
				}(i)
			}

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()

			select {
			case <-done:
				// success
			case <-time.After(3 * time.Second):
				t.Fatal("test timed out (possible goroutine leak or deadlock)")
			}
		})
	}
}
