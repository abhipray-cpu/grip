// Package metrics provides the public metrics interfaces for GRIP.
//
// This package re-exports the metrics types from the internal implementation,
// making them available for external consumers who want to provide custom
// metrics implementations or use the built-in Prometheus/OpenTelemetry sinks.
//
// The Sink interface is the primary extension point. Implement it to
// receive supervisor lifecycle events (start, success, failure, retry, give-up).
//
// Built-in implementations:
//   - metrics.Noop() — no-op sink (default)
//   - prommetrics.New(opts) — Prometheus counters
//   - otelmetrics.New(meter) — OpenTelemetry counters
package metrics

import "github.com/abhipray-cpu/grip/internal/metrics"

// Sink receives supervisor lifecycle events for metrics collection.
//
// Contract:
//   - Implementations MUST be goroutine-safe
//   - Implementations MUST NOT block
//   - Implementations MUST NOT panic (panics are recovered but waste resources)
//   - Supervisor correctness MUST NOT depend on Sink
type Sink = metrics.Sink

// NoopSink is a metrics sink that discards all events.
// It is the default when no metrics provider is configured.
type NoopSink = metrics.NoopSink

// Noop returns a no-op metrics sink.
func Noop() Sink {
	return metrics.Noop()
}

// BindSupervisorHooks converts a Sink into supervisor.Hooks.
// This is used internally by the pipeline but exported for
// advanced use cases.
var BindSupervisorHooks = metrics.BindSupervisorHooks

// ContextData holds request-scoped metric labels.
type ContextData = metrics.ContextData

// WithContext attaches metric metadata to a context.
var WithContext = metrics.WithContext

// FromContext extracts metric metadata from a context.
var FromContext = metrics.FromContext
