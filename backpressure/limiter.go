package backpressure

import "github.com/abhipray-cpu/grip/internal/capacity"

// Limiter is a type alias for capacity.Limiter.
// Kept for backward compatibility within backpressure package.
type Limiter = capacity.Limiter

// NewLimiter creates a new backpressure limiter.
func NewLimiter(max int) *Limiter {
	return capacity.NewLimiter(max)
}
