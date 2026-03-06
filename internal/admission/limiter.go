package admission

import "github.com/abhipray-cpu/grip/internal/capacity"

// Limiter is a type alias for capacity.Limiter.
// Kept for backward compatibility and semantic clarity within admission package.
type Limiter = capacity.Limiter

// NewLimiter creates a new admission limiter.
//
// Semantics:
//
//	capacity > 0  → bounded
//	capacity == 0 → reject all
//	capacity < 0  → unlimited
func NewLimiter(c int) *Limiter {
	return capacity.NewLimiter(c)
}
