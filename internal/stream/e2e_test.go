package stream

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

/*
=================================================
 Helpers
=================================================
*/

func mustFinish(t *testing.T, d time.Duration, fn func()) {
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
 Test-only adapter for KeyedOrdering
=================================================
*/

type keyedOrderingAdapter struct {
	ordering *KeyedFIFOOrdering
	key      string
}

func (k *keyedOrderingAdapter) Wait(ctx context.Context) (ReleaseFunc, error) {
	return k.ordering.Wait(ctx, k.key)
}

func (k *keyedOrderingAdapter) Close() {
	// no-op: shared ordering closed explicitly in test
}

/*
=================================================
 E2E: FIFO + Engine + Supervisor
=================================================
*/

func TestEngine_E2E_FIFO_Basic(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	var mu sync.Mutex
	var executed []int

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		mu.Lock()
		executed = append(executed, msg.Payload)
		mu.Unlock()
		return nil
	})

	for i := 0; i < 5; i++ {
		err := engine.Process(
			context.Background(),
			NewMessage(context.Background(), i, uint64(i)),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}

	for i := 0; i < 5; i++ {
		if executed[i] != i {
			t.Fatalf("FIFO violated: got %v", executed)
		}
	}
}

func TestEngine_E2E_FIFO_Concurrent(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	var (
		mu        sync.Mutex
		execution []int
		counter   atomic.Int32
		wg        sync.WaitGroup
	)

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		seq := int(counter.Add(1))
		mu.Lock()
		execution = append(execution, seq)
		mu.Unlock()
		return nil
	})

	const n = 20
	wg.Add(n)

	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if err := engine.Process(
				context.Background(),
				NewMessage(context.Background(), 0, 0),
			); err != nil {
				t.Errorf("process failed: %v", err)
			}
		}()
	}

	mustFinish(t, time.Second, wg.Wait)

	if len(execution) != n {
		t.Fatalf("expected %d executions, got %d", n, len(execution))
	}

	// Execution sequence MUST be strictly increasing
	for i := 1; i < len(execution); i++ {
		if execution[i] != execution[i-1]+1 {
			t.Fatalf("FIFO violated: %v", execution)
		}
	}
}

/*
=================================================
 E2E: Retry semantics
=================================================
*/

func TestEngine_E2E_RetryUntilSuccess(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	var attempts atomic.Int32

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		attempts.Add(1)
		if msg.Meta.Attempt < 2 {
			return errors.New("fail")
		}
		return nil
	})

	msg := NewMessage(context.Background(), 1, 1).
		WithMaxAttempts(3)

	err := engine.Process(context.Background(), msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
}

func TestEngine_E2E_RetryExhausted(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	var attempts atomic.Int32

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		attempts.Add(1)
		return errors.New("fail")
	})

	msg := NewMessage(context.Background(), 1, 1).
		WithMaxAttempts(2) // 2 retries → 3 executions total

	err := engine.Process(context.Background(), msg)
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
}

/*
=================================================
 E2E: Context cancellation
=================================================
*/

func TestEngine_E2E_ContextCancel(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := engine.Process(ctx, NewMessage(ctx, 1, 1))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
}

/*
=================================================
 E2E: Close semantics
=================================================
*/

func TestEngine_E2E_CloseStopsAdmission(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		return nil
	})

	engine.Close()

	err := engine.Process(context.Background(), NewMessage(context.Background(), 1, 1))
	if !errors.Is(err, ErrOrderingClosed) {
		t.Fatalf("expected ErrOrderingClosed, got %v", err)
	}
}

/*
=================================================
 E2E: Keyed FIFO ordering
=================================================
*/

func TestEngine_E2E_KeyedFIFO(t *testing.T) {
	keyed := NewKeyedFIFOOrdering(0)

	var (
		mu sync.Mutex

		admitA []int
		execA  []int

		admitB []int
		execB  []int
	)

	var seq atomic.Int32

	makeHandler := func(_ string, _ *[]int, exec *[]int) Handler[string] {
		return func(ctx context.Context, msg Message[string]) error {
			id := int(seq.Add(1))

			mu.Lock()
			*exec = append(*exec, id)
			mu.Unlock()

			return nil
		}
	}

	engineA := NewEngine(
		&keyedOrderingAdapter{ordering: keyed, key: "A"},
		makeHandler("A", &admitA, &execA),
	)

	engineB := NewEngine(
		&keyedOrderingAdapter{ordering: keyed, key: "B"},
		makeHandler("B", &admitB, &execB),
	)

	var wg sync.WaitGroup
	wg.Add(4)

	go func() {
		defer wg.Done()
		mu.Lock()
		admitA = append(admitA, len(admitA))
		mu.Unlock()
		_ = engineA.Process(context.Background(), NewMessage(context.Background(), "1", 1))
	}()

	go func() {
		defer wg.Done()
		mu.Lock()
		admitB = append(admitB, len(admitB))
		mu.Unlock()
		_ = engineB.Process(context.Background(), NewMessage(context.Background(), "1", 2))
	}()

	go func() {
		defer wg.Done()
		mu.Lock()
		admitA = append(admitA, len(admitA))
		mu.Unlock()
		_ = engineA.Process(context.Background(), NewMessage(context.Background(), "2", 3))
	}()

	go func() {
		defer wg.Done()
		mu.Lock()
		admitB = append(admitB, len(admitB))
		mu.Unlock()
		_ = engineB.Process(context.Background(), NewMessage(context.Background(), "2", 4))
	}()

	mustFinish(t, time.Second, wg.Wait)

	// Validate FIFO per key
	if len(execA) == 2 && execA[0] > execA[1] {
		t.Fatalf("A FIFO violated: exec=%v", execA)
	}

	if len(execB) == 2 && execB[0] > execB[1] {
		t.Fatalf("B FIFO violated: exec=%v", execB)
	}
}
