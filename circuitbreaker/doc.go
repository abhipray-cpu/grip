// Package circuitbreaker provides circuit breaker protection for gRPC services.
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
// Example:
//
//	cb := circuitbreaker.New(circuitbreaker.Config{
//	    FailureThreshold: 5,
//	    SuccessThreshold: 2,
//	    Timeout:          30 * time.Second,
//	})
//
//	if err := cb.Allow(); err != nil {
//	    return status.Error(codes.Unavailable, "circuit open")
//	}
package circuitbreaker
