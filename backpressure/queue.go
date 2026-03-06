package backpressure

import "github.com/abhipray-cpu/grip/internal/capacity"

// ErrQueueClosed is exported for backward compatibility.
var ErrQueueClosed = capacity.ErrQueueClosed

// Queue is a type alias for capacity.Queue.
// Kept for backward compatibility within backpressure package.
type Queue = capacity.Queue

// NewQueue creates a new FIFO backpressure queue.
func NewQueue() *Queue {
	return capacity.NewQueue()
}
