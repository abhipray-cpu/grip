package loadshed

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// ============================
// Priority Levels
// ============================

// Priority defines the importance of a request.
// Lower numeric values = higher priority.
type Priority int

const (
	// PriorityCritical is the highest priority (e.g., health checks, auth).
	PriorityCritical Priority = iota

	// PriorityHigh is for important business operations.
	PriorityHigh

	// PriorityNormal is the default priority.
	PriorityNormal

	// PriorityLow is for background or batch operations.
	PriorityLow

	// PriorityBestEffort is the lowest priority, shed first.
	PriorityBestEffort
)

// String returns the string representation.
func (p Priority) String() string {
	switch p {
	case PriorityCritical:
		return "critical"
	case PriorityHigh:
		return "high"
	case PriorityNormal:
		return "normal"
	case PriorityLow:
		return "low"
	case PriorityBestEffort:
		return "best-effort"
	default:
		return "unknown"
	}
}

// ============================
// Errors
// ============================

// ErrLoadShed indicates a request was rejected due to load shedding.
var ErrLoadShed = errors.New("request shed due to load")

// IsLoadShed checks whether err is a load shedding rejection.
func IsLoadShed(err error) bool {
	return errors.Is(err, ErrLoadShed)
}

// ============================
// Configuration
// ============================

// Config defines load shedding parameters.
type Config struct {
	// Capacity is the total concurrent request capacity.
	Capacity int

	// PriorityThresholds maps each priority level to the max percentage
	// of capacity it can consume. Requests exceeding the threshold are shed.
	//
	// Example:
	//   {PriorityCritical: 100, PriorityHigh: 80, PriorityNormal: 60, PriorityLow: 30, PriorityBestEffort: 10}
	//
	// This means:
	//   - Critical: always allowed (100% of capacity)
	//   - High: allowed up to 80% utilization
	//   - Normal: allowed up to 60% utilization
	//   - Low: allowed up to 30% utilization
	//   - BestEffort: allowed up to 10% utilization
	//
	// If not set, DefaultThresholds are used.
	PriorityThresholds map[Priority]int

	// OnShed is called when a request is shed. Best-effort, must not block.
	OnShed func(priority Priority, utilization float64)
}

// DefaultThresholds returns the default priority thresholds.
func DefaultThresholds() map[Priority]int {
	return map[Priority]int{
		PriorityCritical:   100,
		PriorityHigh:       80,
		PriorityNormal:     60,
		PriorityLow:        30,
		PriorityBestEffort: 10,
	}
}

func (c *Config) normalize() {
	if c.PriorityThresholds == nil {
		c.PriorityThresholds = DefaultThresholds()
	}
}

// ============================
// Context Key for Priority
// ============================

type priorityKey struct{}

// WithPriority attaches a priority to a context.
func WithPriority(ctx context.Context, p Priority) context.Context {
	return context.WithValue(ctx, priorityKey{}, p)
}

// PriorityFromContext extracts the priority from a context.
// Returns PriorityNormal if not set.
func PriorityFromContext(ctx context.Context) Priority {
	if p, ok := ctx.Value(priorityKey{}).(Priority); ok {
		return p
	}
	return PriorityNormal
}

// ============================
// Shedder
// ============================

// Shedder implements priority-based load shedding.
//
// When capacity utilization exceeds a priority's threshold, requests at
// that priority level (and below) are rejected. Higher-priority requests
// continue to be admitted.
//
// Thread-safe via atomic operations.
type Shedder struct {
	config   Config
	inflight atomic.Int64
	mu       sync.Mutex // only for OnShed callback
}

// NewShedder creates a new load shedder.
func NewShedder(cfg Config) *Shedder {
	cfg.normalize()
	return &Shedder{config: cfg}
}

// Admit checks whether a request at the given priority should be admitted.
//
// Returns nil if admitted (caller MUST call Done when finished).
// Returns ErrLoadShed if the request should be shed.
func (s *Shedder) Admit(priority Priority) error {
	current := s.inflight.Load()
	utilization := float64(current) / float64(s.config.Capacity) * 100

	threshold, ok := s.config.PriorityThresholds[priority]
	if !ok {
		threshold = 0 // unknown priority → reject
	}

	if utilization >= float64(threshold) {
		s.notifyShed(priority, utilization)
		return ErrLoadShed
	}

	// Admit the request
	s.inflight.Add(1)
	return nil
}

// AdmitFromContext extracts priority from context and checks admission.
func (s *Shedder) AdmitFromContext(ctx context.Context) error {
	return s.Admit(PriorityFromContext(ctx))
}

// Done releases one unit of capacity. Must be called after Admit returns nil.
func (s *Shedder) Done() {
	s.inflight.Add(-1)
}

// Utilization returns the current capacity utilization as a percentage.
func (s *Shedder) Utilization() float64 {
	current := s.inflight.Load()
	return float64(current) / float64(s.config.Capacity) * 100
}

// Inflight returns the current number of in-flight requests.
func (s *Shedder) Inflight() int {
	return int(s.inflight.Load())
}

func (s *Shedder) notifyShed(priority Priority, utilization float64) {
	if s.config.OnShed == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	defer func() { _ = recover() }()
	s.config.OnShed(priority, utilization)
}
