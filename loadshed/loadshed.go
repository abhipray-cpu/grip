// Package loadshed provides priority-based load shedding for gRPC execution pipelines.
//
// Load shedding protects services from overload by rejecting lower-priority
// requests when capacity utilization exceeds configurable thresholds.
//
// Priority levels (highest to lowest):
//   - PriorityCritical (100% — always admitted)
//   - PriorityHigh (80%)
//   - PriorityNormal (60%)
//   - PriorityLow (30%)
//   - PriorityBestEffort (10%)
//
// Usage:
//
//	shedder := loadshed.NewShedder(loadshed.Config{
//	    Capacity: 1000,
//	})
//
//	// In handler:
//	ctx := loadshed.WithPriority(ctx, loadshed.PriorityHigh)
//	if err := shedder.AdmitFromContext(ctx); err != nil {
//	    return status.Error(codes.ResourceExhausted, "overloaded")
//	}
//	defer shedder.Done()
//
// Integration with GRIP pipelines:
//
//	u := unary.New(unary.WithLoadShedder(shedder))
package loadshed

import ils "github.com/abhipray-cpu/grip/internal/loadshed"

// Priority defines the importance of a request.
// Lower numeric values = higher priority.
type Priority = ils.Priority

const (
	PriorityCritical   = ils.PriorityCritical
	PriorityHigh       = ils.PriorityHigh
	PriorityNormal     = ils.PriorityNormal
	PriorityLow        = ils.PriorityLow
	PriorityBestEffort = ils.PriorityBestEffort
)

// Config defines load shedding parameters.
type Config = ils.Config

// Shedder implements priority-based load shedding.
type Shedder = ils.Shedder

// ErrLoadShed indicates a request was shed due to load.
var ErrLoadShed = ils.ErrLoadShed

// IsLoadShed checks whether err is a load shedding rejection.
var IsLoadShed = ils.IsLoadShed

// WithPriority attaches a priority to a context.
var WithPriority = ils.WithPriority

// PriorityFromContext extracts priority from a context.
var PriorityFromContext = ils.PriorityFromContext

// DefaultThresholds returns the default priority thresholds.
var DefaultThresholds = ils.DefaultThresholds

// NewShedder creates a new priority-based load shedder.
//
//	shedder := loadshed.NewShedder(loadshed.Config{
//	    Capacity: 1000,
//	})
func NewShedder(cfg Config) *Shedder {
	return ils.NewShedder(cfg)
}
