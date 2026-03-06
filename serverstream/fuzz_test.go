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
	"google.golang.org/grpc"
)

// FuzzEngine_Run validates safety invariants of the server-stream engine.
//
// Invariants:
// - Engine.Run never panics
// - Engine.Run always returns
// - Stream is always closed
// - No deadlock under cancellation / shutdown / admission races
func FuzzEngine_Run(f *testing.F) {
	// ---- Seed corpus ----
	f.Add(int(core.AdmissionSoftAllow), 0, false, false, 1)
	f.Add(int(core.AdmissionHardReject), 0, false, false, 1)
	f.Add(int(core.AdmissionSoftAllowWithSignal), 0, false, false, 1)
	f.Add(int(core.AdmissionSoftAllow), 2, true, false, 3)
	f.Add(int(core.AdmissionSoftAllow), 1, false, true, 5)

	f.Fuzz(func(
		t *testing.T,
		modeInt int,
		capacity int,
		cancelCtx bool,
		triggerShutdown bool,
		messageCount int,
	) {
		// ---- normalize fuzz input ----
		if capacity < 0 {
			capacity = 0
		}
		if capacity > 5 {
			capacity = 5
		}
		if messageCount < 0 {
			messageCount = 0
		}
		if messageCount > 10 {
			messageCount = 10
		}

		mode := core.AdmissionMode(modeInt)

		// ---- safety guard: no test may hang ----
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		// ---- setup engine ----
		shutdown := lifecycle.NewShutdown()

		cfg := buildConfig(
			WithAdmissionLimiter(admission.NewLimiter(capacity)),
			WithShutdown(shutdown),
		)

		engine := NewEngine(cfg)

		fs := &fakeServerStream{
			ctx: ctx,
		}
		stream := NewStream(ctx, fs)

		// ---- optional shutdown trigger ----
		if triggerShutdown {
			go func() {
				time.Sleep(5 * time.Millisecond)
				shutdown.BeginShutdown()
			}()
		}

		// ---- handler ----
		var sends atomic.Int32

		handler := func(execCtx context.Context, s *Stream) error {
			for i := 0; i < messageCount; i++ {
				if cancelCtx && i == 0 {
					cancel()
				}
				_ = s.Send(i)
				sends.Add(1)
			}
			return nil
		}

		// ---- invariant: no panic escapes ----
		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic escaped from Engine.Run: %v", r)
			}
		}()

		// ---- run ----
		_ = engine.Run(ctx, stream, mode, handler)

		// ---- invariants ----

		// Stream must always be closed
		if !stream.closed {
			t.Fatalf("stream was not closed")
		}

		// Engine must not write after close
		_ = stream.Send("after-close") // must not panic
	})
}

func FuzzServerStream_StreamSafety(f *testing.F) {
	// ---- seeds ----
	f.Add(int8(1), int8(0), int8(0)) // normal send
	f.Add(int8(1), int8(1), int8(0)) // close before send
	f.Add(int8(1), int8(0), int8(1)) // cancel before send
	f.Add(int8(5), int8(1), int8(1)) // multiple sends + close + cancel

	f.Fuzz(func(
		t *testing.T,
		sendCount int8,
		closeEarly int8,
		cancelCtx int8,
	) {
		t.Parallel()

		if sendCount < 0 {
			sendCount = 0
		}
		if sendCount > 20 {
			sendCount = 20
		}

		ctx := context.Background()
		if cancelCtx != 0 {
			c, cancel := context.WithCancel(ctx)
			cancel()
			ctx = c
		}

		fs := &fakeServerStream{
			ctx: ctx,
		}
		stream := NewStream(ctx, fs)

		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic escaped: %v", r)
			}
		}()

		if closeEarly != 0 {
			stream.Close()
		}

		var wg sync.WaitGroup

		for i := 0; i < int(sendCount); i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_ = stream.Send(i)
			}(i)
		}

		// Random concurrent close
		wg.Add(1)
		go func() {
			defer wg.Done()
			stream.Close()
		}()

		wg.Wait()
	})
}

func FuzzServerStream_SupervisorExecution(f *testing.F) {
	// ---- seeds ----
	f.Add(int8(0), int8(0), int8(0)) // success
	f.Add(int8(1), int8(0), int8(0)) // error once
	f.Add(int8(2), int8(1), int8(0)) // panic + retry
	f.Add(int8(3), int8(1), int8(1)) // panic + retry + shutdown
	f.Add(int8(5), int8(0), int8(1)) // error spam + shutdown

	f.Fuzz(func(
		t *testing.T,
		failCount int8,
		panicMode int8,
		shutdownEarly int8,
	) {
		t.Parallel()

		if failCount < 0 {
			failCount = 0
		}
		if failCount > 5 {
			failCount = 5
		}

		ctx := context.Background()
		shutdown := lifecycle.NewShutdown()

		cfg := buildConfig(
			WithShutdown(shutdown),
			WithSupervisorPolicy(supervisor.SupervisorPolicy{
				Retry: supervisor.RetryPolicy{
					MaxRetries:   2,
					RetryOnError: true,
					RetryOnPanic: true,
				},
			}),
		)

		engine := NewEngine(cfg)

		fs := &fakeServerStream{ctx: ctx}
		stream := NewStream(ctx, fs)

		var calls atomic.Int32

		handler := func(ctx context.Context, s *Stream) error {
			n := calls.Add(1)

			if shutdownEarly != 0 && n == 1 {
				shutdown.BeginShutdown()
			}

			if panicMode != 0 && n <= int32(failCount) {
				panic("boom")
			}

			if n <= int32(failCount) {
				return errors.New("handler error")
			}

			return nil
		}

		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic escaped supervisor boundary: %v", r)
			}
		}()

		_ = engine.Run(
			ctx,
			stream,
			core.AdmissionSoftAllow,
			handler,
		)

		// --- invariants ---
		if calls.Load() > int32(3) {
			t.Fatalf("handler called too many times: %d", calls.Load())
		}
	})
}

func FuzzServerStream_Interceptor(f *testing.F) {
	// ---- deterministic seeds ----
	f.Add(int8(0), int8(0), int8(0)) // normal
	f.Add(int8(1), int8(0), int8(0)) // handler error
	f.Add(int8(2), int8(0), int8(0)) // handler panic
	f.Add(int8(0), int8(1), int8(0)) // ctx canceled
	f.Add(int8(0), int8(0), int8(1)) // shutdown early
	f.Add(int8(2), int8(1), int8(1)) // panic + cancel + shutdown

	f.Fuzz(func(
		t *testing.T,
		handlerMode int8,
		cancelCtx int8,
		shutdownEarly int8,
	) {
		t.Parallel()

		ctx := context.Background()
		if cancelCtx != 0 {
			c, cancel := context.WithCancel(ctx)
			cancel()
			ctx = c
		}

		shutdown := lifecycle.NewShutdown()

		cfg := buildConfig(
			WithShutdown(shutdown),
		)

		engine := NewEngine(cfg)
		interceptor := StreamServerInterceptor(engine, cfg)

		fs := &fakeServerStream{
			ctx: ctx,
		}

		var calls atomic.Int32

		handler := func(srv any, ss grpc.ServerStream) error {
			calls.Add(1)

			if shutdownEarly != 0 {
				shutdown.BeginShutdown()
			}

			switch handlerMode {
			case 1:
				return errors.New("handler error")
			case 2:
				panic("boom")
			default:
				return nil
			}
		}

		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("panic escaped interceptor: %v", r)
			}
		}()

		_ = interceptor(
			nil,
			fs,
			&grpc.StreamServerInfo{FullMethod: "/test.Service/Stream"},
			handler,
		)

		// ---- invariants ----

		// Handler must not be called excessively
		if calls.Load() > 1 {
			t.Fatalf("handler called too many times: %d", calls.Load())
		}
	})
}
