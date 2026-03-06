// Package metrics provides the metrics sink interface for GRIP.
//
// This package defines the MetricsSink interface that all metrics
// implementations (Prometheus, OpenTelemetry) satisfy. A NoopSink is
// provided as the default, ensuring zero overhead when metrics are disabled.
//
// Sub-packages:
//   - prommetrics: Prometheus counter-based implementation
//   - otelmetrics: OpenTelemetry meter-based implementation
//
// Example:
//
//	sink := prommetrics.New(prommetrics.DefaultOptions())
//	u := unary.New(unary.WithMetricsSink(sink))
package metrics
