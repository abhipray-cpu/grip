package capacity

import "sync/atomic"

// Limiter enforces concurrent execution capacity.
//
// Semantics:
//
//	capacity > 0  → bounded capacity
//	capacity == 0 → no capacity (reject all)
//	capacity < 0  → unlimited capacity
type Limiter struct {
	capacity int64
	inflight atomic.Int64
}

// NewLimiter creates a new capacity limiter.
func NewLimiter(capacity int) *Limiter {
	return &Limiter{
		capacity: int64(capacity),
	}
}

// TryAcquire attempts to acquire one unit of capacity.
// Returns true if capacity was acquired, false otherwise.
func (l *Limiter) TryAcquire() bool {
	switch {
	case l.capacity < 0:
		// unlimited capacity
		return true

	case l.capacity == 0:
		// no capacity available
		return false

	default:
		// bounded capacity
		current := l.inflight.Add(1)
		if current <= l.capacity {
			return true
		}

		// rollback acquisition
		l.inflight.Add(-1)
		return false
	}
}

// Release releases one unit of capacity.
func (l *Limiter) Release() {
	if l.capacity <= 0 {
		return
	}

	l.inflight.Add(-1)
}

// InUse returns the current number of acquired capacity units.
func (l *Limiter) InUse() int {
	return int(l.inflight.Load())
}

// Capacity returns the configured capacity limit.
// Returns negative values to indicate unlimited capacity.
func (l *Limiter) Capacity() int {
	return int(l.capacity)
}
