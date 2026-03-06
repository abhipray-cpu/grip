package backpressure

import (
	"context"
	"sync"

	"github.com/abhipray-cpu/grip/internal/errors"
)

// Controller coordinates backpressure decisions using
// policy, limiter, and queue.
type Controller struct {
	mu      sync.Mutex
	policy  Policy
	limiter *Limiter
	queue   *Queue
}

func NewController(
	policy Policy,
	queue *Queue,
	limiter *Limiter,
) *Controller {
	return &Controller{
		policy:  policy,
		queue:   queue,
		limiter: limiter,
	}
}

// Acquire decides whether execution may proceed.
//
// Contract:
// - acquired == true  → caller MUST call Release(true)
// - acquired == false → caller MUST NOT call Release
func (c *Controller) Acquire(ctx context.Context) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// 1. Fast path: immediate capacity
	if c.limiter.TryAcquire() {
		return true, nil
	}

	// 2. Capacity exhausted → resolve by policy
	switch c.policy {

	case PolicyHardReject:
		return false, errors.ErrAdmissionRejected

	case PolicySoftAllow:
		// Allowed to run without consuming capacity
		return false, nil

	case PolicySoftAllowWithSignal:
		return false, errors.ErrAdmissionSignaled

	case PolicyQueue:
		// Must NOT hold the lock while waiting
		c.mu.Unlock()
		err := c.queue.Wait(ctx)
		c.mu.Lock()

		if err != nil {
			return false, err
		}

		// Woken → must acquire capacity
		if c.limiter.TryAcquire() {
			return true, nil
		}

		// Defensive fallback (should never happen)
		return false, errors.ErrAdmissionRejected

	default:
		return false, errors.ErrAdmissionRejected
	}
}

// Release releases capacity and wakes one queued waiter.
func (c *Controller) Release(acquired bool) {
	if !acquired {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	c.limiter.Release()
	c.queue.Release()
}

// Close shuts down the queue and unblocks all waiters.
func (c *Controller) Close() {
	c.queue.Close()
}
