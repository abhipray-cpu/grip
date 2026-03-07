package clientstream_test

import (
	"context"
	"sync"
	"testing"

	"github.com/abhipray-cpu/grip/backpressure"
	"github.com/abhipray-cpu/grip/clientstream"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 FUZZ — Client Stream
===========================================================

Goals:
- No panics
- No deadlocks
- No duplicate execution
- No dropped messages
- Liveness under concurrency

IMPORTANT:
Queue + capacity=0 is UNDEFINED in current design,
so fuzz explicitly avoids it.
*/

func FuzzClientStream(f *testing.F) {
	// ----------------------------
	// Seed corpus (SAFE ONLY)
	// ----------------------------
	f.Add(1, 1)
	f.Add(5, 1)
	f.Add(10, 2)
	f.Add(50, 5)
	f.Add(100, 10)

	f.Fuzz(func(t *testing.T, messageCount int, capacity int) {
		// ----------------------------
		// Constrain fuzz domain
		// ----------------------------
		if messageCount <= 0 || messageCount > 200 {
			return
		}

		// Queue + capacity <= 0 is undefined → skip
		if capacity <= 0 || capacity > 50 {
			return
		}

		ctx := context.Background()

		var (
			executed []uint64
			mu       sync.Mutex
			wg       sync.WaitGroup
		)

		handler := func(ctx context.Context, msg stream.Message[int]) error {
			mu.Lock()
			executed = append(executed, msg.Meta.Sequence)
			mu.Unlock()
			return nil
		}

		// FIFO ordering
		ordering := &fifoOrderingAdapter{
			inner: stream.NewFIFOOrdering(0),
		}

		controller := backpressure.NewController(
			backpressure.PolicyQueue,
			backpressure.NewQueue(),
			backpressure.NewLimiter(capacity),
		)

		shutdown := lifecycle.NewShutdown()

		gate := clientstream.NewGate(ordering, controller, shutdown)
		engine := clientstream.NewEngine(handler)

		// ----------------------------
		// Drive concurrent messages
		// ----------------------------
		for i := 0; i < messageCount; i++ {
			wg.Add(1)
			seq := uint64(i)

			go func() {
				defer wg.Done()

				msg := stream.NewMessage(ctx, int(seq), seq)

				release, err := gate.Admit(ctx, "")
				if err != nil {
					// Queue policy should not reject
					t.Error("unexpected admission error:", err)
					return
				}
				defer release()

				if err := engine.Process(ctx, msg); err != nil {
					t.Error("execution error:", err)
				}
			}()
		}

		wg.Wait()

		// ----------------------------
		// Invariants
		// ----------------------------

		// 1. All messages executed
		if len(executed) != messageCount {
			t.Fatalf(
				"message loss: executed=%d want=%d",
				len(executed),
				messageCount,
			)
		}

		// 2. No duplicates
		seen := make(map[uint64]bool, messageCount)
		for _, seq := range executed {
			if seen[seq] {
				t.Fatalf("duplicate execution detected: %d", seq)
			}
			seen[seq] = true
		}

		// 3. No missing messages
		for i := 0; i < messageCount; i++ {
			if !seen[uint64(i)] {
				t.Fatalf("missing execution for seq %d", i)
			}
		}
	})
}
