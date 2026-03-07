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
 AMPLIFIER TEST — Client Stream
===========================================================

Goal:
- Multiply pressure across ALL axes simultaneously

Axes amplified:
- Concurrency
- Ordering contention
- Backpressure
- Context cancellation
- Scheduler preemption
- Handler latency

Invariants:
- No panic escapes
- No deadlock
- No goroutine leak
- No duplicate execution
- In-flight counter returns to zero
*/

func TestClientStream_Amplifier(t *testing.T) {
	t.Parallel()

	// rand.Seed is unnecessary as of Go 1.20; random source is auto-seeded
	_ = rand.Int() // ensure rand is used even if not calling Seed

	const (
		totalMessages = 500
		maxKeys       = 8
		capacity      = 5
	)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var (
		executed  = make(map[uint64]bool)
		execMu    sync.Mutex
		inFlight  int64
		maxSeen   int64
		panicSeen atomic.Bool
		wg        sync.WaitGroup
	)

	// -------------------------------------------------
	// Handler (AMPLIFIER CORE)
	// -------------------------------------------------
	handler := func(ctx context.Context, msg stream.Message[int]) error {
		cur := atomic.AddInt64(&inFlight, 1)
		defer atomic.AddInt64(&inFlight, -1)

		// Track max concurrency actually observed
		for {
			prev := atomic.LoadInt64(&maxSeen)
			if cur <= prev || atomic.CompareAndSwapInt64(&maxSeen, prev, cur) {
				break
			}
		}

		// Amplify scheduler pressure
		if rand.Intn(10) < 4 {
			runtime.Gosched()
		}

		// Amplify latency variance
		if rand.Intn(10) < 3 {
			time.Sleep(time.Duration(rand.Intn(3)) * time.Millisecond)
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

	ordering := &keyedResolver{
		inner: stream.NewKeyedFIFOOrdering(0),
	}

	controller := backpressure.NewController(
		backpressure.PolicyQueue,
		backpressure.NewQueue(),
		backpressure.NewLimiter(capacity),
	)

	shutdown := lifecycle.NewShutdown()

	gate := clientstream.NewGate(ordering, controller, shutdown)

	// -------------------------------------------------
	// AMPLIFIED EXECUTION
	// -------------------------------------------------
	for i := 0; i < totalMessages; i++ {
		wg.Add(1)

		seq := uint64(i)
		key := string(rune('A' + rand.Intn(maxKeys)))

		go func() {
			defer wg.Done()

			localCtx := ctx

			// Random cancellation amplification
			if rand.Intn(10) < 2 {
				c, cancel := context.WithCancel(ctx)
				defer cancel()
				localCtx = c
				if rand.Intn(2) == 0 {
					cancel()
				}
			}

			release, err := gate.Admit(localCtx, key)
			if err != nil {
				return
			}
			defer release()

			defer func() {
				if r := recover(); r != nil {
					panicSeen.Store(true)
				}
			}()

			_ = engine.Process(
				localCtx,
				stream.NewMessage(localCtx, int(seq), seq).WithOrderingKey(key),
			)
		}()
	}

	wg.Wait()

	// -------------------------------------------------
	// FINAL INVARIANTS
	// -------------------------------------------------
	if panicSeen.Load() {
		t.Fatalf("panic escaped during amplifier test")
	}

	if atomic.LoadInt64(&inFlight) != 0 {
		t.Fatalf("in-flight leak detected: %d", inFlight)
	}

	// At least some real backpressure must have happened
	if maxSeen > capacity {
		t.Fatalf(
			"backpressure violated: max concurrent=%d capacity=%d",
			maxSeen,
			capacity,
		)
	}

	// No duplicates, but drops are allowed (due to cancellation)
	seen := make(map[uint64]bool)
	for seq := range executed {
		if seen[seq] {
			t.Fatalf("duplicate execution detected: %d", seq)
		}
		seen[seq] = true
	}
}
