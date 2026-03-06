package stream

import (
	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

/*
===========================================================
 StreamConfig — Unified Configuration
===========================================================

StreamConfig consolidates the standard configuration pattern
used across all stream types (Unary, ServerStream, etc).

Previously, each stream duplicated:
- Options pattern (builder)
- Default values
- Validation logic

StreamConfig provides:
- Single source of truth for configuration
- Consistent builder pattern
- Reusable validation
- Type-safe configuration

Note: StreamConfig integrates with PipelineConfig to ensure
all pipeline-related fields are properly configured.
*/

// StreamConfig holds unified configuration for all stream types.
//
// This struct consolidates the configuration patterns from:
// - Unary (Options struct with builder pattern)
// - ServerStream (Config struct with builder pattern)
//
// It provides a single standard that all streams can use.
type StreamConfig struct {
	// Pipeline configuration
	AdmissionLimiter *admission.Limiter
	SupervisorPolicy supervisor.SupervisorPolicy
	Shutdown         core.ShutdownCoordinator
	MetricsSink      metrics.Sink

	// Stream-specific parameters
	AdmissionMode   core.AdmissionMode // For ServerStream
	DefaultDeadline int64              // For Unary (nanoseconds)
	Name            string             // For identification
}

// DefaultStreamConfig creates a StreamConfig with sensible defaults.
func DefaultStreamConfig() StreamConfig {
	return StreamConfig{
		AdmissionLimiter: admission.NewLimiter(-1), // unlimited
		SupervisorPolicy: supervisor.DefaultSupervisorPolicy(),
		Shutdown:         nil, // Must be provided
		MetricsSink:      metrics.Noop(),
		AdmissionMode:    core.AdmissionSoftAllow,
		DefaultDeadline:  0,
		Name:             "stream",
	}
}

// ToPipelineConfig converts StreamConfig to PipelineConfig.
//
// This is useful for stream implementations that need to
// create a pipeline using the factory.
func (sc *StreamConfig) ToPipelineConfig(hooks supervisor.Hooks) *PipelineConfig {
	return &PipelineConfig{
		AdmissionLimiter: sc.AdmissionLimiter,
		SupervisorPolicy: sc.SupervisorPolicy,
		Shutdown:         sc.Shutdown,
		SupervisorHooks:  hooks,
		MetricsSink:      sc.MetricsSink,
	}
}

// StreamConfigBuilder provides a fluent API for building StreamConfig.
type StreamConfigBuilder struct {
	config StreamConfig
}

// NewStreamConfigBuilder creates a new builder with defaults.
func NewStreamConfigBuilder() *StreamConfigBuilder {
	return &StreamConfigBuilder{
		config: DefaultStreamConfig(),
	}
}

// WithAdmissionLimiter sets the admission limiter.
func (b *StreamConfigBuilder) WithAdmissionLimiter(limiter *admission.Limiter) *StreamConfigBuilder {
	b.config.AdmissionLimiter = limiter
	return b
}

// WithAdmissionMode sets the admission mode.
func (b *StreamConfigBuilder) WithAdmissionMode(mode core.AdmissionMode) *StreamConfigBuilder {
	b.config.AdmissionMode = mode
	return b
}

// WithShutdown sets the shutdown coordinator.
func (b *StreamConfigBuilder) WithShutdown(shutdown core.ShutdownCoordinator) *StreamConfigBuilder {
	b.config.Shutdown = shutdown
	return b
}

// WithSupervisorPolicy sets the supervisor policy.
func (b *StreamConfigBuilder) WithSupervisorPolicy(policy supervisor.SupervisorPolicy) *StreamConfigBuilder {
	b.config.SupervisorPolicy = policy
	return b
}

// WithMetricsSink sets the metrics sink.
func (b *StreamConfigBuilder) WithMetricsSink(sink metrics.Sink) *StreamConfigBuilder {
	b.config.MetricsSink = sink
	return b
}

// WithDefaultDeadline sets the default deadline (in nanoseconds).
func (b *StreamConfigBuilder) WithDefaultDeadline(deadline int64) *StreamConfigBuilder {
	b.config.DefaultDeadline = deadline
	return b
}

// WithName sets the stream name for identification.
func (b *StreamConfigBuilder) WithName(name string) *StreamConfigBuilder {
	b.config.Name = name
	return b
}

// Build returns the constructed StreamConfig.
func (b *StreamConfigBuilder) Build() StreamConfig {
	return b.config
}

// Validate ensures the configuration is sound.
//
// Validates:
// - Shutdown coordinator is not nil
// - AdmissionLimiter is not nil
// - MetricsSink is not nil
func (sc *StreamConfig) Validate() error {
	if sc.Shutdown == nil {
		return &streamConfigError{"Shutdown must not be nil"}
	}
	if sc.AdmissionLimiter == nil {
		return &streamConfigError{"AdmissionLimiter must not be nil"}
	}
	if sc.MetricsSink == nil {
		return &streamConfigError{"MetricsSink must not be nil"}
	}
	return nil
}

// streamConfigError represents a configuration error.
type streamConfigError struct {
	msg string
}

func (e *streamConfigError) Error() string {
	return "stream config: " + e.msg
}

func (e *streamConfigError) Is(target error) bool {
	_, ok := target.(*streamConfigError)
	return ok
}
