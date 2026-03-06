package bidistream

import "time"

/*
===========================================================
 Options — Bidirectional Stream Configuration
===========================================================

This file defines ALL the configuration knobs for the Grip
bidirectional stream.

Design rules:
- Options are immutable after session start.
- Defaults must be safe and conservative.
- No logic, no side effects
- Every option document an invariant or policy

If behavior needs to change, it should be configurable here
not hardcoded in execution paths.
*/

// Options configure the behavior of a bidirectional stream.
type Options struct {
	Inbound  InboundOptions
	Outbound OutboundOptions
	Retry    RetryOptions
	Shutdown ShutdownOptions
	Metrics  MetricsOptions
}

/*
-----------------------------------------------------------
 Inbound Flow Options (Client → Server)
-----------------------------------------------------------
*/

type InboundOptions struct {
	// Ordering controls inbound message ordering.
	Ordering OrderingOptions

	// Backpressure controls inbound admission under Load
	Backpressure BackpressureOptions

	// DrainOnClientClose controls whether in-flight inbound
	// messages are allowed to finish after client half-close
	DrainOnClientClose bool
}

/*
-----------------------------------------------------------
 Outbound Flow Options (Server → Client)
-----------------------------------------------------------
*/

type OutboundOptions struct {
	// Ordering controls outbound response ordering.
	Ordering OrderingOptions

	// Backpressure controls send-side pressure.
	Backpressure BackpressureOptions

	// FailFast determines whether outbound errors
	// immediately terminates the session
	FailFast bool
}

/*
-----------------------------------------------------------
 Ordering Options
-----------------------------------------------------------
*/

type OrderingOptions struct {
	// Mode defines the ordering strategy
	Mode OrderingMode

	// Capacity limits waiting messages.
	// 0 means unbounded
	Capacity int
}

type OrderingMode int

const (
	// Global FIFO ordering across the entire system.
	OrderingFIFO OrderingMode = iota

	// FIFO ordering per key
	OrderingKeyedFIFO
)

/*
-----------------------------------------------------------
 Backpressure Options
-----------------------------------------------------------
*/

type BackpressureOptions struct {
	// Policy defines pressure handling behavior
	Policy BackpressurePolicy

	// Capacity limits concurrent executions.
	// 0 means unlimited.
	Capacity int

	// QueueCapacity limits waiting messages.
	// Only applies when policy = BackpressureQueue
	// 0 means unbounded
	QueueCapacity int
}

type BackpressurePolicy int

const (
	// Reject immediately when capacity is exhausted
	BackpressureHardReject BackpressurePolicy = iota

	// Queue until capacity becomes available
	BackpressureQueue

	// Allow execution even when capacity is exhausted
	BackpressureSoftAllow

	// Allow execution and emit pressure signal
	BackpressureSoftAllowWithSignal
)

/*
-----------------------------------------------------------
 Retry Options
-----------------------------------------------------------
*/

type RetryOptions struct {
	// MaxAttempts defines retry budget per message.
	// 0 disables retries.
	MaxAttempts int

	// Backoff defines delay between retries.
	// Zero means no delay.
	Backoff time.Duration
}

/*
-----------------------------------------------------------
 Shutdown Options
-----------------------------------------------------------
*/

type ShutdownOptions struct {
	// GracePeriod defines how long the session waits
	// for in-flight work to complete before force close.
	GracePeriod time.Duration

	// DrainInboundOnShutdown controls whether inbound
	// messages are drained on shutdown.
	DrainInboundOnShutdown bool

	// DrainOutboundOnShutdown controls whether outbound
	// sends are drained on shutdown.
	DrainOutboundOnShutdown bool
}

/*
-----------------------------------------------------------
 Metrics Options
-----------------------------------------------------------
*/

type MetricsOptions struct {
	// Enabled toggles metrics emission.
	Enabled bool

	// IncludePayloadSize determines whether payload sizes
	// are recorded (may be expensive).
	IncludePayloadSize bool
}

/*
-----------------------------------------------------------
 Defaults
-----------------------------------------------------------
*/

// DefaultOptions return safe defaults
func DefaultOptions() Options {
	return Options{
		Inbound: InboundOptions{
			Ordering: OrderingOptions{
				Mode:     OrderingFIFO,
				Capacity: 0,
			},
			Backpressure: BackpressureOptions{
				Policy:        BackpressureQueue,
				Capacity:      0,
				QueueCapacity: 0,
			},
			DrainOnClientClose: true,
		},
		Outbound: OutboundOptions{
			Ordering: OrderingOptions{
				Mode:     OrderingFIFO,
				Capacity: 0,
			},
			Backpressure: BackpressureOptions{
				Policy:        BackpressureQueue,
				Capacity:      0,
				QueueCapacity: 0,
			},
			FailFast: true,
		},
		Retry: RetryOptions{
			MaxAttempts: 0,
			Backoff:     0,
		},
		Shutdown: ShutdownOptions{
			GracePeriod:             0,
			DrainInboundOnShutdown:  true,
			DrainOutboundOnShutdown: true,
		},
		Metrics: MetricsOptions{
			Enabled:            true,
			IncludePayloadSize: false,
		},
	}
}
