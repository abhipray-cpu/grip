// Package dynconfig provides dynamic configuration with atomic reads.
//
// DynConfig allows runtime updates to configuration values without restarts.
// Reads are lock-free (~1.8 ns) using atomic.Value, making it suitable for
// hot-path configuration such as rate limits and feature flags.
//
// Example:
//
//	cfg := dynconfig.New(initialConfig)
//	current := cfg.Get() // atomic read, ~1.8 ns
//	cfg.Set(newConfig)   // atomic write with change notification
package dynconfig
