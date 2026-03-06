// Package circuitbreaker provides circuit breaker protection for gRPC execution pipelines.
//
// The circuit breaker prevents cascading failures by monitoring error rates
// and temporarily blocking requests to unhealthy backends.
//
// State machine:
//
//	Closed   → (failures >= threshold) → Open
//	Open     → (timeout elapsed)       → HalfOpen
//	HalfOpen → (successes >= threshold) → Closed
//	HalfOpen → (any failure)            → Open
//
// Usage:
//
//	cb := circuitbreaker.New(circuitbreaker.Config{
//	    FailureThreshold: 5,
//	    SuccessThreshold: 2,
//	    Timeout:          30 * time.Second,
//	})
//
//	// In your handler:
//	if err := cb.Allow(); err != nil {
//	    return err // circuit is open
//	}
//	err := doWork()
//	if err != nil {
//	    cb.RecordFailure()
//	} else {
//	    cb.RecordSuccess()
//	}
//
// Integration with GRIP pipelines:
//
//	u := unary.New(unary.WithCircuitBreaker(cb))
package circuitbreaker

import icb "github.com/abhipray-cpu/grip/internal/circuitbreaker"

// State represents the circuit breaker state.
//
//   - StateClosed: normal operation, requests flow through
//   - StateOpen: circuit tripped, requests rejected immediately
//   - StateHalfOpen: testing recovery, limited requests allowed
type State = icb.State

const (
	// StateClosed is the normal operating state.
	StateClosed = icb.StateClosed

	// StateOpen means the circuit is tripped.
	StateOpen = icb.StateOpen

	// StateHalfOpen means the circuit is testing recovery.
	StateHalfOpen = icb.StateHalfOpen
)

// Config defines the circuit breaker parameters.
type Config = icb.Config

// Breaker implements the circuit breaker pattern.
type Breaker = icb.Breaker

// ErrCircuitOpen indicates the circuit breaker is open.
var ErrCircuitOpen = icb.ErrCircuitOpen

// IsCircuitOpen checks whether err is a circuit breaker rejection.
var IsCircuitOpen = icb.IsCircuitOpen

// New creates a new circuit breaker with the given configuration.
func New(cfg Config) *Breaker {
	return icb.NewBreaker(cfg)
}

// DefaultConfig returns sensible defaults:
//   - FailureThreshold: 5
//   - SuccessThreshold: 2
//   - Timeout: 30 seconds
//   - HalfOpenMaxRequests: 1
var DefaultConfig = icb.DefaultConfig
