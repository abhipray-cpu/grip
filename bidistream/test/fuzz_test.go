// bidistream/test/fuzz_test.go
package test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/bidistream"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 FUZZ TESTS — Bidirectional Stream
===========================================================

Invariant-driven fuzzing.
No golden outputs. No brittle assumptions.
*/

//
// ---------------------------------------------------------
// helpers
// ---------------------------------------------------------
//

func fuzzCtx() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 300*time.Millisecond)
}

func mustNotPanic(t *testing.T, fn func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic escaped: %v", r)
		}
	}()
	fn()
}

//
// ---------------------------------------------------------
// F1) StreamState FSM transitions
// ---------------------------------------------------------
//

func FuzzStreamStateTransitions(f *testing.F) {
	f.Add(uint8(0))
	f.Fuzz(func(t *testing.T, seed uint8) {
		s := bidistream.NewStreamState()

		states := []bidistream.State{
			bidistream.StateInit,
			bidistream.StateOpen,
			bidistream.StateClientClosed,
			bidistream.StateServerClosed,
			bidistream.StateDraining,
			bidistream.StateClosed,
		}

		for i := 0; i < int(seed%20); i++ {
			from := states[seed%uint8(len(states))]
			to := states[(seed+uint8(i))%uint8(len(states))]
			s.Transition(from, to)
		}

		// invariant: terminal is immutable
		if s.Load() == bidistream.StateClosed {
			for _, st := range states {
				s.Transition(bidistream.StateClosed, st)
				if s.Load() != bidistream.StateClosed {
					t.Fatalf("terminal state mutated")
				}
			}
		}
	})
}

//
// ---------------------------------------------------------
// F2) Session lifecycle fuzzing
// ---------------------------------------------------------
//

func FuzzSessionLifecycle(f *testing.F) {
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(t *testing.T, ops []byte) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		s := bidistream.NewSession(ctx, bidistream.DefaultOptions())

		mustNotPanic(t, func() {
			for _, b := range ops {
				switch b % 4 {
				case 0:
					s.Open()
				case 1:
					_ = s.ClientClose()
				case 2:
					_ = s.ServerClose()
				case 3:
					s.Shutdown(context.Canceled, true)
				}
			}
		})
	})
}

//
// ---------------------------------------------------------
// F3) Receiver Receive fuzzing
// ---------------------------------------------------------
//

func FuzzReceiverReceive(f *testing.F) {
	f.Add([]byte{1, 2})

	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
		s.Open()

		engine := bidistream.NewEngine(
			stream.NewFIFOOrdering(0),
			func(ctx context.Context, msg stream.Message[int]) error {
				if len(data)%3 == 0 {
					panic("handler panic")
				}
				return nil
			},
		)

		r := bidistream.NewReceiver(
			s,
			engine,
			&orderingAdapter{p: stream.NewFIFOOrdering(0)},
			&noopBackpressure{},
		)

		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic escaped Receiver.Receive: %v", r)
				}
			}()

			for i, b := range data {
				_ = r.Receive(ctx, i, "k", uint64(b))
			}
		}()

		// No assertion on terminal state — inbound panic is NON-terminal by design
	})
}

//
// ---------------------------------------------------------
// F4) Sender Send fuzzing
// ---------------------------------------------------------
//

func FuzzSenderSend(f *testing.F) {
	f.Add([]byte{1})
	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
		s.Open()

		engine := bidistream.NewEngine(
			stream.NewFIFOOrdering(0),
			func(ctx context.Context, msg stream.Message[int]) error {
				if len(data)%2 == 0 {
					panic("send panic")
				}
				return context.Canceled
			},
		)

		sender := bidistream.NewSender(
			s,
			engine,
			&orderingAdapter{p: stream.NewFIFOOrdering(0)},
			&noopBackpressure{},
		)

		mustNotPanic(t, func() {
			for i := range data {
				_ = sender.Send(ctx, i, "k", uint64(i))
			}
		})
	})
}

//
// ---------------------------------------------------------
// F5) Bidirectional concurrency fuzzing
// ---------------------------------------------------------
//

func FuzzConcurrentSendReceive(f *testing.F) {
	f.Add(uint8(5))
	f.Fuzz(func(t *testing.T, n uint8) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
		s.Open()

		engine := bidistream.NewEngine(
			stream.NewFIFOOrdering(0),
			func(ctx context.Context, msg stream.Message[int]) error {
				return nil
			},
		)

		r := bidistream.NewReceiver(s, engine, &orderingAdapter{p: stream.NewFIFOOrdering(0)}, &noopBackpressure{})
		sender := bidistream.NewSender(s, engine, &orderingAdapter{p: stream.NewFIFOOrdering(0)}, &noopBackpressure{})

		var wg sync.WaitGroup

		for i := 0; i < int(n); i++ {
			wg.Add(2)

			go func(i int) {
				defer wg.Done()
				_ = r.Receive(ctx, i, "k", uint64(i))
			}(i)

			go func(i int) {
				defer wg.Done()
				_ = sender.Send(ctx, i, "k", uint64(i))
			}(i)
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			t.Fatalf("deadlock detected")
		}
	})
}

//
// ---------------------------------------------------------
// F6) Ordering release safety
// ---------------------------------------------------------
//

func FuzzOrderingReleaseSafety(f *testing.F) {
	f.Add([]byte{1})
	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		o := stream.NewFIFOOrdering(0)

		mustNotPanic(t, func() {
			for range data {
				release, err := o.Wait(ctx)
				if err == nil {
					release()
				}
			}
			o.Close()
		})
	})
}

//
// ---------------------------------------------------------
// F7) Backpressure acquire/release safety
// ---------------------------------------------------------
//

func FuzzBackpressureAcquireRelease(f *testing.F) {
	f.Add(uint8(3))
	f.Fuzz(func(t *testing.T, cap uint8) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		bp := &noopBackpressure{}

		mustNotPanic(t, func() {
			for i := 0; i < int(cap)+2; i++ {
				token, _ := bp.Acquire(ctx)
				bp.Release(token)
			}
		})
	})
}

//
// ---------------------------------------------------------
// F8) Context cancellation propagation
// ---------------------------------------------------------
//

func FuzzContextCancellation(f *testing.F) {
	f.Add([]byte{1})
	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := context.WithCancel(context.Background())

		s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
		s.Open()

		cancel()

		time.Sleep(10 * time.Millisecond)

		// invariant: must not block or panic
	})
}

//
// ---------------------------------------------------------
// F9) Shutdown race conditions
// ---------------------------------------------------------
//

func FuzzShutdownRaces(f *testing.F) {
	f.Add([]byte{1})
	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
		s.Open()

		var wg sync.WaitGroup

		for range data {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s.Shutdown(context.Canceled, true)
			}()
		}

		wg.Wait()
	})
}

//
// ---------------------------------------------------------
// F10) Full pipeline fuzzing
// ---------------------------------------------------------
//

func FuzzFullPipeline(f *testing.F) {
	f.Add([]byte{1, 2, 3})
	f.Fuzz(func(t *testing.T, data []byte) {
		ctx, cancel := fuzzCtx()
		defer cancel()

		s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
		s.Open()

		engine := bidistream.NewEngine(
			stream.NewFIFOOrdering(0),
			func(ctx context.Context, msg stream.Message[int]) error {
				if len(data)%4 == 0 {
					panic("boom")
				}
				return nil
			},
		)

		r := bidistream.NewReceiver(s, engine, &orderingAdapter{p: stream.NewFIFOOrdering(0)}, &noopBackpressure{})
		sender := bidistream.NewSender(s, engine, &orderingAdapter{p: stream.NewFIFOOrdering(0)}, &noopBackpressure{})

		mustNotPanic(t, func() {
			for i := range data {
				_ = r.Receive(ctx, i, "k", uint64(i))
				_ = sender.Send(ctx, i, "k", uint64(i))
			}
		})
	})
}
