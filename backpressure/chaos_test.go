package backpressure

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"
)

func TestController_Chaos(t *testing.T) {
	// rand.Seed is unnecessary as of Go 1.20; random source is auto-seeded
	_ = rand.Int() // ensure rand is used even if not calling Seed

	ctrl := NewController(
		PolicyQueue,
		NewQueue(),
		NewLimiter(3),
	)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	var wg sync.WaitGroup

	for i := 0; i < 100; i++ {
		wg.Add(1)

		go func(id int) {
			defer wg.Done()

			localCtx, localCancel :=
				context.WithTimeout(ctx, time.Duration(rand.Intn(200))*time.Millisecond)
			defer localCancel()

			acquired, err := ctrl.Acquire(localCtx)
			if err != nil {
				return
			}

			// Random execution time
			time.Sleep(time.Duration(rand.Intn(50)) * time.Millisecond)

			// Random release or skip
			if acquired && rand.Intn(10) > 2 {
				ctrl.Release(true)
			}
		}(i)
	}

	// Random chaos actions
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			default:
				switch rand.Intn(3) {
				case 0:
					ctrl.queue.Release()
				case 1:
					ctrl.Close()
				case 2:
					time.Sleep(5 * time.Millisecond)
				}
			}
		}
	}()

	wg.Wait()
}
