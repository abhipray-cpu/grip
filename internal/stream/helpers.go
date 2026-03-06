package stream

/*
===========================================================
 Helper Functions — Common Patterns
===========================================================

This file consolidates reusable helper functions for:
- Validating stream configuration
- Building options patterns
- Applying option slices

These helpers are used by stream implementations
to reduce code duplication across Unary, ServerStream, etc.

Previously, each stream duplicated these patterns:
- validateOptions() — check required fields
- applyOptions() — apply option slices
- buildConfig() — build and validate config

Now they're in one place.
*/

// ValidateStreamConfig is a helper that validates configuration
// using the StreamConfig Validate() method.
//
// This can be called by stream implementations that use StreamConfig.
func ValidateStreamConfig(config StreamConfig) error {
	return config.Validate()
}

// ApplyStreamConfigOptions applies a slice of builder functions
// to construct a StreamConfig with defaults.
//
// This is a generic helper for streams that use option patterns.
// Usage:
//
//	config := ApplyStreamConfigOptions(
//		func(sc *StreamConfig) { sc.Name = "my-stream" },
//		func(sc *StreamConfig) { sc.AdmissionMode = core.AdmissionHardReject },
//	)
func ApplyStreamConfigOptions(opts ...func(*StreamConfig)) StreamConfig {
	cfg := DefaultStreamConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	return cfg
}

// BuildStreamConfigWithValidation applies options and validates.
//
// This is the typical pattern: apply options, then validate.
// Returns error if validation fails.
func BuildStreamConfigWithValidation(opts ...func(*StreamConfig)) (StreamConfig, error) {
	cfg := ApplyStreamConfigOptions(opts...)
	if err := cfg.Validate(); err != nil {
		return StreamConfig{}, err
	}
	return cfg, nil
}

// MustBuildStreamConfig applies options and validates.
//
// Panics if validation fails. Use this when config errors should
// be caught during initialization (typical for gRPC servers).
func MustBuildStreamConfig(opts ...func(*StreamConfig)) StreamConfig {
	cfg, err := BuildStreamConfigWithValidation(opts...)
	if err != nil {
		panic(err)
	}
	return cfg
}
