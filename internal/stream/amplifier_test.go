package stream

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

/*
=================================================
 FIFO amplifier
=================================================
*/

func TestAmplifier_FIFO(t *testing.T) {
	o := NewFIFOOrdering(0)

	const goroutines = 1000
	var wg sync.WaitGroup
	wg.Add(goroutines)

	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			release, err := o.Wait(context.Background())
			if err != nil {
				return
			}
			time.Sleep(time.Microsecond)
			release()
		}()
	}

	mustComplete(t, 5*time.Second, wg.Wait)
}

/*
=================================================
 Keyed FIFO amplifier
=================================================
*/

func TestAmplifier_KeyedFIFO(t *testing.T) {
	o := NewKeyedFIFOOrdering(0)

	const (
		keys = 10
		jobs = 2000
	)

	var wg sync.WaitGroup
	wg.Add(jobs)

	for i := 0; i < jobs; i++ {
		go func(i int) {
			defer wg.Done()
			key := fmt.Sprintf("key-%d", i%keys)

			release, err := o.Wait(context.Background(), key)
			if err != nil {
				return
			}

			time.Sleep(time.Microsecond)
			release()
		}(i)
	}

	mustCompleteKeyed(t, 10*time.Second, wg.Wait)
}

/*
=================================================
 Engine amplifier
=================================================
*/

func TestAmplifier_Engine(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		time.Sleep(time.Microsecond)
		return nil
	})

	const n = 2000
	var wg sync.WaitGroup
	wg.Add(n)

	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			_ = engine.Process(
				context.Background(),
				NewMessage(context.Background(), i, uint64(i)),
			)
		}(i)
	}

	mustComplete(t, 10*time.Second, wg.Wait)
}
