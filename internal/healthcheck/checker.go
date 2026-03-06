package healthcheck

import (
	"context"
	"sync"
	"sync/atomic"
)

// ============================
// Health Status
// ============================

// Status represents the health of a component.
type Status int32

const (
	// StatusServing indicates the component is healthy and serving.
	StatusServing Status = iota

	// StatusNotServing indicates the component is unhealthy.
	StatusNotServing

	// StatusUnknown indicates the health is unknown.
	StatusUnknown
)

// String returns the string representation.
func (s Status) String() string {
	switch s {
	case StatusServing:
		return "SERVING"
	case StatusNotServing:
		return "NOT_SERVING"
	case StatusUnknown:
		return "UNKNOWN"
	default:
		return "UNKNOWN"
	}
}

// ============================
// Health Checker
// ============================

// CheckFunc is a function that checks the health of a dependency.
// Returns nil if healthy, an error otherwise.
type CheckFunc func(ctx context.Context) error

// Checker tracks the health of multiple components and provides
// an aggregate health status.
//
// Compatible with gRPC Health Checking Protocol (grpc.health.v1):
// the Status values map directly to grpc health statuses.
//
// Thread-safe via atomic operations and sync.RWMutex.
type Checker struct {
	mu         sync.RWMutex
	components map[string]*component
	overall    atomic.Int32
}

type component struct {
	check  CheckFunc
	status atomic.Int32
}

// NewChecker creates a new health checker.
func NewChecker() *Checker {
	c := &Checker{
		components: make(map[string]*component),
	}
	c.overall.Store(int32(StatusServing))
	return c
}

// Register adds a named health check.
//
// The check function is called by RunChecks to determine component health.
// If check is nil, the component status must be set manually via SetStatus.
func (c *Checker) Register(name string, check CheckFunc) {
	c.mu.Lock()
	defer c.mu.Unlock()

	comp := &component{check: check}
	comp.status.Store(int32(StatusUnknown))
	c.components[name] = comp
}

// SetStatus manually sets the health status of a component.
func (c *Checker) SetStatus(name string, status Status) {
	c.mu.RLock()
	comp, ok := c.components[name]
	c.mu.RUnlock()

	if !ok {
		return
	}

	comp.status.Store(int32(status))
	c.recalculate()
}

// GetStatus returns the health status of a specific component.
// Returns StatusUnknown if the component is not registered.
func (c *Checker) GetStatus(name string) Status {
	c.mu.RLock()
	comp, ok := c.components[name]
	c.mu.RUnlock()

	if !ok {
		return StatusUnknown
	}
	return Status(comp.status.Load())
}

// Overall returns the aggregate health status.
// Returns StatusNotServing if ANY component is not serving.
func (c *Checker) Overall() Status {
	return Status(c.overall.Load())
}

// RunChecks executes all registered check functions and updates statuses.
func (c *Checker) RunChecks(ctx context.Context) map[string]Status {
	c.mu.RLock()
	names := make([]string, 0, len(c.components))
	comps := make([]*component, 0, len(c.components))
	for name, comp := range c.components {
		names = append(names, name)
		comps = append(comps, comp)
	}
	c.mu.RUnlock()

	results := make(map[string]Status, len(names))
	var wg sync.WaitGroup

	for i, comp := range comps {
		if comp.check == nil {
			results[names[i]] = Status(comp.status.Load())
			continue
		}

		wg.Add(1)
		go func(name string, comp *component) {
			defer wg.Done()
			defer func() {
				if r := recover(); r != nil {
					comp.status.Store(int32(StatusNotServing))
				}
			}()

			err := comp.check(ctx)
			if err != nil {
				comp.status.Store(int32(StatusNotServing))
			} else {
				comp.status.Store(int32(StatusServing))
			}
		}(names[i], comp)
	}

	wg.Wait()

	// Build results after all checks complete
	for i, comp := range comps {
		results[names[i]] = Status(comp.status.Load())
	}

	c.recalculate()
	return results
}

// recalculate updates the overall status based on individual components.
func (c *Checker) recalculate() {
	c.mu.RLock()
	defer c.mu.RUnlock()

	overall := StatusServing
	for _, comp := range c.components {
		s := Status(comp.status.Load())
		switch s {
		case StatusNotServing:
			c.overall.Store(int32(StatusNotServing))
			return
		case StatusUnknown:
			overall = StatusUnknown
		}
	}
	c.overall.Store(int32(overall))
}

// ComponentNames returns the names of all registered components.
func (c *Checker) ComponentNames() []string {
	c.mu.RLock()
	defer c.mu.RUnlock()

	names := make([]string, 0, len(c.components))
	for name := range c.components {
		names = append(names, name)
	}
	return names
}
