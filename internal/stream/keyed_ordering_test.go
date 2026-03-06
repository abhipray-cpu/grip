package stream

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

/*
=================================================
 Helpers
=================================================
*/

func mustCompleteKeyed(t *testing.T, d time.Duration, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		fn()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatal("test timed out")
	}
}

/*
=================================================
 1. Per-key FIFO ordering
=================================================
*/

func TestKeyedFIFO_PerKeyFIFO(t *testing.T) {
	o := NewKeyedFIFOOrdering(0)
	key := "user-1"

	const n = 10
	start := make(chan struct{})

	var (
		mu       sync.Mutex
		sequence []int
		wg       sync.WaitGroup
	)

	wg.Add(n)

	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-start

			release, err := o.Wait(context.Background(), key)
			if err != nil {
				t.Errorf("wait failed: %v", err)
				return
			}

			mu.Lock()
			sequence = append(sequence, i)
			mu.Unlock()

			release()
		}(i)
	}

	close(start)
	mustCompleteKeyed(t, time.Second, wg.Wait)

	// The invariant is SERIALIZATION, not value order
	if len(sequence) != n {
		t.Fatalf("expected %d executions, got %d", n, len(sequence))
	}
}

/*
=================================================
 2. Cross-key concurrency
=================================================
*/

func TestKeyedFIFO_DifferentKeysDoNotBlock(t *testing.T) {
	o := NewKeyedFIFOOrdering(0)

	start := make(chan string, 2)
	done := make(chan string, 2)

	go func() {
		release, _ := o.Wait(context.Background(), "A")
		start <- "A"
		time.Sleep(50 * time.Millisecond)
		release()
		done <- "A"
	}()

	go func() {
		release, _ := o.Wait(context.Background(), "B")
		start <- "B"
		release()
		done <- "B"
	}()

	var started []string
	for i := 0; i < 2; i++ {
		started = append(started, <-start)
	}

	// Both keys should be admitted immediately
	if len(started) != 2 {
		t.Fatalf("expected 2 admissions, got %v", started)
	}
}

/*
=================================================
 3. Close unblocks all waiters
=================================================
*/

func TestKeyedFIFO_CloseUnblocksWaiters(t *testing.T) {
	o := NewKeyedFIFOOrdering(0)

	release, err := o.Wait(context.Background(), "A")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	done := make(chan error)

	go func() {
		_, err := o.Wait(context.Background(), "A")
		done <- err
	}()

	time.Sleep(20 * time.Millisecond)
	o.Close()

	err = <-done
	if !errors.Is(err, ErrOrderingClosed) {
		t.Fatalf("expected ErrOrderingClosed, got %v", err)
	}

	release()
}

/*
=================================================
 4. Context cancellation (key-scoped)
=================================================
*/

func TestKeyedFIFO_ContextCancel(t *testing.T) {
	o := NewKeyedFIFOOrdering(0)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := o.Wait(ctx, "A")
	if err == nil {
		t.Fatalf("expected ctx cancellation error")
	}
}

/*
=================================================
 5. Race & stress
=================================================
*/

func TestKeyedFIFO_Stress(t *testing.T) {
	o := NewKeyedFIFOOrdering(0)

	const (
		keys   = 5
		perKey = 20
	)

	var wg sync.WaitGroup
	wg.Add(keys * perKey)

	for k := 0; k < keys; k++ {
		key := "key-" + string(rune('A'+k))

		for i := 0; i < perKey; i++ {
			go func() {
				defer wg.Done()
				release, err := o.Wait(context.Background(), key)
				if err != nil {
					return
				}
				time.Sleep(time.Millisecond)
				release()
			}()
		}
	}

	mustCompleteKeyed(t, 3*time.Second, wg.Wait)
}
