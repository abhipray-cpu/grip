package stream

import (
	"context"
	"sync"
	"sync/atomic"
)

// FIFOOrdering provides FIFO admission with full support for
// cancellation and close semantics.
//
// Guarantees:
//   - FIFO safety
//   - No lost wakeups
//   - Correct handling of ctx cancellation
//   - Close unblocks all waiters
//
// Non-guarantees:
//   - Starvation freedom under adversarial cancellation storms
type waiter struct {
	ch chan struct{}
}

type FIFOOrdering struct {
	mu       sync.Mutex
	queue    []*waiter
	capacity int
	closed   atomic.Bool
}

func NewFIFOOrdering(capacity int) *FIFOOrdering {
	return &FIFOOrdering{capacity: capacity}
}

func (o *FIFOOrdering) Wait(ctx context.Context) (ReleaseFunc, error) {
	w := &waiter{ch: make(chan struct{}, 1)}

	o.mu.Lock()
	if o.closed.Load() {
		o.mu.Unlock()
		return nil, ErrOrderingClosed
	}
	if o.capacity > 0 && len(o.queue) >= o.capacity {
		o.mu.Unlock()
		return nil, ErrQueueFull
	}

	o.queue = append(o.queue, w)
	o.signalHeadLocked()
	o.mu.Unlock()

	for {
		select {
		case <-w.ch:
			// woke up → must re-check state
		case <-ctx.Done():
			o.remove(w)
			return nil, ctx.Err()
		}

		if ctx.Err() != nil {
			o.remove(w)
			return nil, ctx.Err()
		}
		if o.closed.Load() {
			o.remove(w)
			return nil, ErrOrderingClosed
		}

		o.mu.Lock()
		if len(o.queue) > 0 && o.queue[0] == w {
			o.mu.Unlock()
			break
		}
		o.mu.Unlock()
	}

	released := atomic.Bool{}

	return func() {
		if !released.CompareAndSwap(false, true) {
			return
		}
		o.advance()
	}, nil
}

func (o *FIFOOrdering) advance() {
	o.mu.Lock()
	defer o.mu.Unlock()

	if len(o.queue) == 0 {
		return
	}
	o.queue = o.queue[1:]
	o.signalHeadLocked()
}

func (o *FIFOOrdering) remove(w *waiter) {
	o.mu.Lock()
	defer o.mu.Unlock()

	for i, x := range o.queue {
		if x == w {
			o.queue = append(o.queue[:i], o.queue[i+1:]...)
			o.signalHeadLocked()
			return
		}
	}
}

func (o *FIFOOrdering) signalHeadLocked() {
	if len(o.queue) > 0 {
		select {
		case o.queue[0].ch <- struct{}{}:
		default:
		}
	}
}

func (o *FIFOOrdering) Close() {
	if !o.closed.CompareAndSwap(false, true) {
		return
	}

	o.mu.Lock()
	defer o.mu.Unlock()

	for _, w := range o.queue {
		select {
		case w.ch <- struct{}{}:
		default:
		}
	}
	o.queue = nil
}
