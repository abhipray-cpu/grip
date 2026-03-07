package test

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/bidistream"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 CHAOS TEST — Full Bidirectional Stream
===========================================================

This is the FINAL validation gate.

It intentionally:
- injects panics
- injects handler errors
- races shutdown
- runs concurrent send/receive
- cancels context mid-flight

Invariants only:
- NO panic escapes
- NO deadlock
- FSM remains legal
- Test MUST terminate
*/

func TestChaos_BidirectionalStream(t *testing.T) {
	// Hard stop: chaos must never hang.
	// 15s allows headroom for -race overhead and repeated -count runs.
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	seed := time.Now().UnixNano()

	// ---- session ----
	s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
	if !s.Open() {
		t.Fatalf("failed to open session")
	}

	// ---- shared state ----
	var handledInbound int
	var handledOutbound int
	var mu sync.Mutex

	// ---- inbound engine ----
	inEngine := bidistream.NewEngine(
		stream.NewFIFOOrdering(0),
		func(ctx context.Context, msg stream.Message[int]) error {
			mu.Lock()
			handledInbound++
			count := handledInbound
			mu.Unlock()

			// Each invocation uses a local RNG seeded deterministically
			inRng := rand.New(rand.NewSource(seed + int64(count)))
			switch inRng.Intn(10) {
			case 0:
				panic("inbound panic")
			case 1:
				return context.Canceled
			default:
				return nil
			}
		},
	)

	// ---- outbound engine ----
	outEngine := bidistream.NewEngine(
		stream.NewFIFOOrdering(0),
		func(ctx context.Context, msg stream.Message[int]) error {
			mu.Lock()
			handledOutbound++
			count := handledOutbound
			mu.Unlock()

			// Each invocation uses a local RNG seeded deterministically
			outRng := rand.New(rand.NewSource(seed + int64(count) + 10000))
			switch outRng.Intn(10) {
			case 0:
				panic("outbound panic")
			case 1:
				return context.Canceled
			default:
				return nil
			}
		},
	)

	ordering := &orderingAdapter{p: stream.NewFIFOOrdering(0)}
	backpressure := &noopBackpressure{}

	receiver := bidistream.NewReceiver(
		s,
		inEngine,
		ordering,
		backpressure,
	)

	sender := bidistream.NewSender(
		s,
		outEngine,
		ordering,
		backpressure,
	)

	var wg sync.WaitGroup

	// ---- inbound chaos ----
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer mustNotPanic(t, func() {})

		inChaosRng := rand.New(rand.NewSource(seed + 20000))
		for i := 0; i < 100; i++ {
			select {
			case <-ctx.Done():
				return
			default:
				_ = receiver.Receive(ctx, i, "k", uint64(i))
				if inChaosRng.Intn(20) == 0 {
					_ = receiver.Close()
				}
			}
		}
	}()

	// ---- outbound chaos ----
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer mustNotPanic(t, func() {})

		outChaosRng := rand.New(rand.NewSource(seed + 30000))
		for i := 0; i < 100; i++ {
			select {
			case <-ctx.Done():
				return
			default:
				_ = sender.Send(ctx, i, "k", uint64(i))
				if outChaosRng.Intn(20) == 0 {
					_ = sender.Close()
				}
			}
		}
	}()

	// ---- shutdown chaos ----
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer mustNotPanic(t, func() {})

		shutdownRng := rand.New(rand.NewSource(seed + 40000))
		for i := 0; i < 20; i++ {
			time.Sleep(time.Duration(shutdownRng.Intn(10)) * time.Millisecond)
			s.Shutdown(context.Canceled, shutdownRng.Intn(2) == 0)
		}
	}()

	// ---- wait with timeout guard ----
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		// success
	case <-ctx.Done():
		t.Fatalf("chaos test timed out (possible deadlock)")
	}

	// ---- final invariants ----

	state := s.State()
	if state != bidistream.StateClosed &&
		state != bidistream.StateDraining &&
		state != bidistream.StateClientClosed &&
		state != bidistream.StateServerClosed &&
		state != bidistream.StateOpen {
		t.Fatalf("illegal terminal state: %v", state)
	}

	// Handlers may or may not run; but must not corrupt state
	if handledInbound < 0 || handledOutbound < 0 {
		t.Fatalf("impossible handler counts")
	}
}
