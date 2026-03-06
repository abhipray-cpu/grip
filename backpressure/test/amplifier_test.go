package backpressuretest

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/backpressure"
)

func TestController_Amplifier(t *testing.T) {
	const (
		capacity = 10
		workers  = 500
		rounds   = 50
	)

	ctrl := backpressure.NewController(
		backpressure.PolicyQueue,
		backpressure.NewQueue(),
		backpressure.NewLimiter(capacity),
	)
	var inUse atomic.Int32
	var max atomic.Int32

	for r := 0; r < rounds; r++ {
		var wg sync.WaitGroup

		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()

				ctx, cancel :=
					context.WithTimeout(context.Background(), 500*time.Millisecond)
				defer cancel()

				acquired, err := ctrl.Acquire(ctx)
				if err != nil || !acquired {
					return
				}

				n := inUse.Add(1)
				for {
					m := max.Load()
					if n <= m || max.CompareAndSwap(m, n) {
						break
					}
				}

				time.Sleep(2 * time.Millisecond)

				inUse.Add(-1)
				ctrl.Release(true)
			}()
		}

		wg.Wait()
	}

	if max.Load() > capacity {
		t.Fatalf("capacity exceeded: %d > %d", max.Load(), capacity)
	}
}
