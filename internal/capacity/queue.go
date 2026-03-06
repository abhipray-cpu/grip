package capacity

import (
	"context"
	"errors"
	"sync"
)

// ErrQueueClosed is returned when the queue is shut down.
var ErrQueueClosed = errors.New("capacity queue closed")

// waiter represents a single entity waiting for capacity to become available.
type waiter struct {
	ctx  context.Context
	done chan struct{}
}

// Queue provides FIFO (First In, First Out) waiting for capacity.
// When capacity becomes available, waiters are released in the order they arrived.
type Queue struct {
	mu     sync.Mutex
	closed bool
	waitq  []*waiter
}

// NewQueue creates a new FIFO capacity queue.
func NewQueue() *Queue {
	return &Queue{
		waitq: make([]*waiter, 0),
	}
}

// Wait blocks the caller until either:
// - The caller is released (capacity became available), or
// - ctx is canceled
//
// Returns ErrQueueClosed if the queue is shut down.
func (q *Queue) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	w := &waiter{
		ctx:  ctx,
		done: make(chan struct{}),
	}

	// Enqueue waiter
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return ErrQueueClosed
	}
	q.waitq = append(q.waitq, w)
	q.mu.Unlock()

	// Block until released or canceled
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		q.remove(w)
		return ctx.Err()
	}
}

// Release wakes exactly one waiter (FIFO order).
func (q *Queue) Release() {
	q.mu.Lock()
	if q.closed || len(q.waitq) == 0 {
		q.mu.Unlock()
		return
	}

	w := q.waitq[0]
	q.waitq = q.waitq[1:]
	q.mu.Unlock()

	close(w.done)
}

// Close shuts down the queue and wakes all waiting goroutines.
func (q *Queue) Close() {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return
	}

	q.closed = true
	waiters := q.waitq
	q.waitq = nil
	q.mu.Unlock()

	// Wake all waiting goroutines
	for _, w := range waiters {
		close(w.done)
	}
}

// remove removes a specific waiter from the queue if present.
func (q *Queue) remove(target *waiter) {
	q.mu.Lock()
	defer q.mu.Unlock()

	for i, w := range q.waitq {
		if w == target {
			copy(q.waitq[i:], q.waitq[i+1:])
			q.waitq = q.waitq[:len(q.waitq)-1]
			return
		}
	}
}
