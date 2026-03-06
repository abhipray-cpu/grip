package dynconfig

import (
	"sync"
	"sync/atomic"
)

// ============================
// Dynamic Value
// ============================

// Value holds a configuration value that can be swapped atomically at runtime.
//
// This is the fundamental building block for dynamic configuration.
// Any policy or config struct can be wrapped in a Value for hot-swapping.
//
// Thread-safe: reads use atomic.Value, writes use sync.Mutex.
type Value[T any] struct {
	val       atomic.Value
	mu        sync.Mutex
	listeners []func(old, new T)
}

// NewValue creates a new dynamic value with an initial setting.
func NewValue[T any](initial T) *Value[T] {
	v := &Value[T]{}
	v.val.Store(initial)
	return v
}

// Get returns the current value. Lock-free read.
func (v *Value[T]) Get() T {
	return v.val.Load().(T)
}

// Set atomically replaces the value and notifies listeners.
func (v *Value[T]) Set(newVal T) {
	v.mu.Lock()
	defer v.mu.Unlock()

	old := v.val.Load().(T)
	v.val.Store(newVal)

	for _, fn := range v.listeners {
		go safeNotify(fn, old, newVal)
	}
}

// OnChange registers a callback that fires when the value changes.
// The callback receives the old and new values.
// Callbacks are best-effort and must not block.
func (v *Value[T]) OnChange(fn func(old, new T)) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.listeners = append(v.listeners, fn)
}

func safeNotify[T any](fn func(old, new T), old, new T) {
	defer func() { _ = recover() }()
	fn(old, new)
}

// ============================
// Snapshot
// ============================

// Snapshot captures the current state of all registered dynamic values.
// Useful for debugging and logging current configuration.
type Snapshot struct {
	mu     sync.RWMutex
	values map[string]any
}

// NewSnapshot creates a new configuration snapshot.
func NewSnapshot() *Snapshot {
	return &Snapshot{
		values: make(map[string]any),
	}
}

// Register records a named value in the snapshot.
func (s *Snapshot) Register(name string, getter func() any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.values[name] = getter
}

// Capture returns the current values of all registered configurations.
func (s *Snapshot) Capture() map[string]any {
	s.mu.RLock()
	defer s.mu.RUnlock()

	result := make(map[string]any, len(s.values))
	for name, getter := range s.values {
		if fn, ok := getter.(func() any); ok {
			result[name] = fn()
		}
	}
	return result
}
