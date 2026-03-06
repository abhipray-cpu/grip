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

func mustComplete(t *testing.T, d time.Duration, fn func()) {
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
 FIFO Ordering Tests
=================================================
*/

func TestFIFOOrdering_BasicSequential(t *testing.T) {
	o := NewFIFOOrdering(0)

	var order []int
	var mu sync.Mutex

	for i := 0; i < 5; i++ {
		release, err := o.Wait(context.Background())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		mu.Lock()
		order = append(order, i)
		mu.Unlock()

		release()
	}

	for i := range order {
		if order[i] != i {
			t.Fatalf("expected %d got %d", i, order[i])
		}
	}
}

func TestFIFOOrdering_ConcurrentAdmission(t *testing.T) {
	o := NewFIFOOrdering(0)

	const n = 10
	start := make(chan struct{})

	var (
		mu       sync.Mutex
		executed []int
		wg       sync.WaitGroup
	)

	wg.Add(n)

	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-start

			release, err := o.Wait(context.Background())
			if err != nil {
				t.Errorf("wait failed: %v", err)
				return
			}

			mu.Lock()
			executed = append(executed, i)
			mu.Unlock()

			release()
		}(i)
	}

	close(start)
	mustFinish(t, time.Second, wg.Wait)

	// ONLY check monotonic execution count
	if len(executed) != n {
		t.Fatalf("expected %d executions, got %d", n, len(executed))
	}
}

func TestFIFOOrdering_CapacityEnforced(t *testing.T) {
	o := NewFIFOOrdering(1)

	release, err := o.Wait(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	_, err = o.Wait(context.Background())
	if !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull, got %v", err)
	}

	release()
}

func TestFIFOOrdering_ContextCancel(t *testing.T) {
	o := NewFIFOOrdering(0)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := o.Wait(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

func TestFIFOOrdering_ClosePreventsAdmission(t *testing.T) {
	o := NewFIFOOrdering(0)
	o.Close()

	_, err := o.Wait(context.Background())
	if !errors.Is(err, ErrOrderingClosed) {
		t.Fatalf("expected ErrOrderingClosed, got %v", err)
	}
}

func TestFIFOOrdering_CloseUnblocksWaiters(t *testing.T) {
	o := NewFIFOOrdering(0)

	release, err := o.Wait(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	done := make(chan error)

	go func() {
		_, err := o.Wait(context.Background())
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

func TestFIFOOrdering_ReleaseIdempotent(t *testing.T) {
	o := NewFIFOOrdering(0)

	release, err := o.Wait(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Multiple calls must be safe
	release()
	release()
	release()
}
