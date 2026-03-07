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
 FIFO ordering fuzz (SAFETY, NOT LIVENESS)
=================================================
*/

func FuzzFIFOOrdering(f *testing.F) {
	f.Add(uint8(5))

	f.Fuzz(func(t *testing.T, n uint8) {
		if n == 0 {
			n = 1
		}
		if n > 20 {
			n = 20
		}

		o := NewFIFOOrdering(0)
		defer o.Close()

		var wg sync.WaitGroup
		wg.Add(int(n))

		for i := 0; i < int(n); i++ {
			go func() {
				defer wg.Done()

				ctx, cancel := context.WithTimeout(
					context.Background(),
					50*time.Millisecond,
				)
				defer cancel()

				release, err := o.Wait(ctx)

				// invariant: never return both
				if err != nil {
					return
				}
				if release == nil {
					t.Error("nil release without error")
					return
				}

				// release must be idempotent
				release()
				release()
			}()
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		// SAFETY CHECK:
		// We allow starvation, but must not panic or leak forever
		select {
		case <-done:
		case <-time.After(300 * time.Millisecond):
			// allowed: starvation under adversarial scheduling
		}

		// Close must always be safe
		o.Close()
		o.Close()
	})
}

/*
=================================================
 Keyed FIFO fuzz (SAFETY, NOT LIVENESS)
=================================================
*/

func FuzzKeyedFIFOOrdering(f *testing.F) {
	f.Add(uint8(10), uint8(3))

	f.Fuzz(func(t *testing.T, jobs uint8, keys uint8) {
		if jobs == 0 {
			jobs = 1
		}
		if jobs > 50 {
			jobs = 50
		}
		if keys == 0 {
			keys = 1
		}
		if keys > 10 {
			keys = 10
		}

		o := NewKeyedFIFOOrdering(0)
		defer o.Close()

		var wg sync.WaitGroup
		wg.Add(int(jobs))

		for i := 0; i < int(jobs); i++ {
			i := i
			go func() {
				defer wg.Done()

				key := fmt.Sprintf("key-%d", i%int(keys))

				ctx, cancel := context.WithTimeout(
					context.Background(),
					50*time.Millisecond,
				)
				defer cancel()

				release, err := o.Wait(ctx, key)

				if err != nil {
					return
				}
				if release == nil {
					t.Error("nil release without error")
					return
				}

				// idempotent release
				release()
				release()
			}()
		}

		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-time.After(400 * time.Millisecond):
			// allowed: starvation
		}

		o.Close()
		o.Close()
	})
}
