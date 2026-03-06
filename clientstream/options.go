package clientstream

import "time"

// ==========================================================
// Client Stream Options
// ==========================================================

// Options configure client-side stream behavior.
// It is immutable once the stream starts.
type Options struct {
	// Ordering controls message processing order.
	Ordering OrderingOptions

	// Backpressure controls admission under load.
	Backpressure BackpressureOptions

	// Retry controls per-message retry behavior.
	Retry RetryOptions

	// Shutdown controls graceful termination.
	Shutdown ShutdownOptions
}

// OrderingOptions defines how messages are ordered.
type OrderingOptions struct {
	// Mode determines ordering strategy.
	// Default: OrderingFIFO
	Mode OrderingMode

	// capacity limits number of waiting messages.
	// 0 means unbounded.
	Capacity int
}

type OrderingMode int

const (
	// Global FIFO ordering across entire stream.
	OrderingFIFO OrderingMode = iota

	// FIFO ordering per key
	OrderingKeyedFIFO
)

// BackpressureOptions defines behavior under load
type BackpressureOptions struct {
	// Policy defines how pressure is handled
	// Default: BackpressureQueue
	Policy BackpressurePolicy

	// Capacity is the max concurrent in-flight executions.
	// 0 means unlimited.
	Capacity int

	// QueueCapacity limits number of waiting message.
	// Only applies when policy is BackpressureQueue.
	// 0 means unbounded.
	QueueCapacity int
}

type BackpressurePolicy int

const (
	// Reject immediately when capacity is exhausted.
	BackpressureHardReject BackpressurePolicy = iota

	// Queue until capacity available.
	BackpressureQueue

	// Allow execution even when capacity exhausted.
	BackpressureSoftAllow

	// Allow execution but signal pressure.
	BackpressureSoftAllowWithSignal
)

// RetryOptions controls per-message retries.
type RetryOptions struct {
	// MaxAttempts defines retry budget per message.
	// 0 disables retries.
	MaxAttempts int

	// Backoff defines delay between retries.
	// Zero means no delay.
	Backoff time.Duration
}

// ShutdownOptions controls graceful termination.
type ShutdownOptions struct {
	// GracefulPeriod defines how long to wait for in-flight
	// messages to complete before force shutdown.
	GracePeriod time.Duration

	// DrainOnClose waits for ordering queues to drain
	// before rejecting new messages.
	DrainOnClose bool
}

// DefaultOptions return safe defaults.
func DefaultOptions() Options {
	return Options{
		Ordering: OrderingOptions{
			Mode:     OrderingFIFO,
			Capacity: 0,
		},
		Backpressure: BackpressureOptions{
			Policy:        BackpressureQueue,
			Capacity:      0,
			QueueCapacity: 0,
		},
		Retry: RetryOptions{
			MaxAttempts: 0,
			Backoff:     0,
		},
		Shutdown: ShutdownOptions{
			GracePeriod:  0,
			DrainOnClose: true,
		},
	}
}
