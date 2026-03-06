package stream

import (
	"context"
	"errors"
	"testing"
	"time"
)

/*
=================================================
 Chaos: close during execution
=================================================
*/

func TestChaos_CloseDuringExecution(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		time.Sleep(5 * time.Millisecond)
		return nil
	})

	go func() {
		time.Sleep(2 * time.Millisecond)
		engine.Close()
	}()

	for i := 0; i < 20; i++ {
		_ = engine.Process(
			context.Background(),
			NewMessage(context.Background(), i, uint64(i)),
		)
	}
}

/*
=================================================
 Chaos: handler panic
=================================================
*/

func TestChaos_HandlerPanic(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		panic("boom")
	})

	var panicked bool

	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
			}
		}()

		_ = engine.Process(
			context.Background(),
			NewMessage(context.Background(), 1, 1),
		)
	}()

	// ---- invariant ----
	if panicked {
		t.Fatalf("panic escaped internal stream engine")
	}
}

/*
=================================================
 Chaos: retry + close race
=================================================
*/

func TestChaos_RetryAndCloseRace(t *testing.T) {
	ordering := NewFIFOOrdering(0)

	engine := NewEngine(ordering, func(ctx context.Context, msg Message[int]) error {
		return errors.New("fail")
	})

	msg := NewMessage(context.Background(), 1, 1).
		WithMaxAttempts(5)

	go func() {
		time.Sleep(3 * time.Millisecond)
		engine.Close()
	}()

	_ = engine.Process(context.Background(), msg)
}
