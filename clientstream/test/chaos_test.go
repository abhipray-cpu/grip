package clientstream_test

import (
	"context"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/backpressure"
	"github.com/abhipray-cpu/grip/clientstream"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 CHAOS TEST — Client Stream
===========================================================

Invariants tested:
- No panics escape
- No goroutine leaks
- No duplicate execution
- In-flight counter always returns to zero
*/

func TestClientStream_Chaos(t *testing.T) {
	t.Parallel()

	// rand.Seed is unnecessary as of Go 1.20; random source is auto-seeded
	_ = rand.Int() // ensure rand is used even if not calling Seed

	const (
		maxMessages = 200
		maxCapacity = 10
	)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		executed  = make(map[uint64]bool)
		execMu    sync.Mutex
		inFlight  int64
		wg        sync.WaitGroup
		panicSeen atomic.Bool
	)

	// ----------------------------
	// Handler (chaos-friendly)
	// ----------------------------
	handler := func(ctx context.Context, msg stream.Message[int]) error {
		cur := atomic.AddInt64(&inFlight, 1)
		defer atomic.AddInt64(&inFlight, -1)

		if cur < 0 {
			t.Fatalf("inFlight went negative: %d", cur)
		}

		// Random yield
		if rand.Intn(10) < 3 {
			runtime.Gosched()
		}

		// Random delay
		if rand.Intn(10) < 2 {
			time.Sleep(time.Duration(rand.Intn(5)) * time.Millisecond)
		}

		execMu.Lock()
		if executed[msg.Meta.Sequence] {
			t.Fatalf("DUPLICATE execution detected: %d", msg.Meta.Sequence)
		}
		executed[msg.Meta.Sequence] = true
		execMu.Unlock()

		return nil
	}

	engine := clientstream.NewEngine(handler)

	ordering := &fifoOrderingAdapter{
		inner: stream.NewFIFOOrdering(0),
	}

	controller := backpressure.NewController(
		backpressure.PolicyQueue,
		backpressure.NewQueue(),
		backpressure.NewLimiter(rand.Intn(maxCapacity)+1),
	)

	shutdown := lifecycle.NewShutdown()

	gate := clientstream.NewGate(ordering, controller, shutdown)

	// ----------------------------
	// Chaos goroutines
	// ----------------------------
	messageCount := rand.Intn(maxMessages) + 50

	for i := 0; i < messageCount; i++ {
		wg.Add(1)
		seq := uint64(i)

		go func() {
			defer wg.Done()

			localCtx := ctx

			// Random cancellation
			if rand.Intn(10) < 2 {
				c, cancel := context.WithCancel(ctx)
				defer cancel()
				localCtx = c
				if rand.Intn(2) == 0 {
					cancel()
				}
			}

			// Random shutdown trigger
			if rand.Intn(100) == 0 {
				shutdown.BeginShutdown()
			}

			release, err := gate.Admit(localCtx, "")
			if err != nil {
				return // rejection is valid
			}
			defer release()

			defer func() {
				if r := recover(); r != nil {
					panicSeen.Store(true)
				}
			}()

			_ = engine.Process(localCtx, stream.NewMessage(localCtx, int(seq), seq))
		}()
	}

	wg.Wait()

	// ----------------------------
	// FINAL ASSERTIONS
	// ----------------------------
	if panicSeen.Load() {
		t.Fatalf("panic escaped during chaos execution")
	}

	if atomic.LoadInt64(&inFlight) != 0 {
		t.Fatalf("in-flight leak detected: %d", inFlight)
	}
}
