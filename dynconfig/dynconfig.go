// Package dynconfig provides dynamic configuration for GRIP execution pipelines.
//
// Value[T] is the fundamental building block: it holds any configuration
// value (e.g., supervisor policy, admission limit) that can be swapped
// atomically at runtime without restarting the service.
//
// Usage:
//
//	// Create a dynamic admission limit
//	limit := dynconfig.NewValue(100)
//
//	// Read the current value (lock-free)
//	current := limit.Get()
//
//	// Update at runtime (atomic swap)
//	limit.Set(200)
//
//	// Listen for changes
//	limit.OnChange(func(old, new int) {
//	    log.Printf("admission limit changed: %d → %d", old, new)
//	})
//
// Snapshot provides a registry for debugging active configuration:
//
//	snap := dynconfig.NewSnapshot()
//	snap.Register("admission_limit", func() any { return limit.Get() })
//	fmt.Println(snap.Capture()) // {"admission_limit": 200}
package dynconfig

import idc "github.com/abhipray-cpu/grip/internal/dynconfig"

// Value holds a configuration value that can be swapped atomically at runtime.
//
// Thread-safe: reads are lock-free (atomic.Value), writes use sync.Mutex.
type Value[T any] = idc.Value[T]

// Snapshot captures the current state of all registered dynamic values.
type Snapshot = idc.Snapshot

// NewValue creates a new dynamic configuration value.
//
//	limit := dynconfig.NewValue(100)          // int
//	policy := dynconfig.NewValue(myPolicy)    // SupervisorPolicy
//	timeout := dynconfig.NewValue(5*time.Second) // time.Duration
func NewValue[T any](initial T) *Value[T] {
	return idc.NewValue(initial)
}

// NewSnapshot creates a new configuration snapshot for debugging.
func NewSnapshot() *Snapshot {
	return idc.NewSnapshot()
}
