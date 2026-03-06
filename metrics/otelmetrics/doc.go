// Package otelmetrics provides an OpenTelemetry metrics sink for GRIP supervisor events.
//
// It records counters for execution starts, successes, failures, retries,
// and give-ups using the OpenTelemetry Go SDK.
//
// # Usage
//
//	sink := otelmetrics.New(otelmetrics.WithMeterProvider(provider))
//	handler := unary.New(unary.WithMetricsSink(sink))
//
// The sink implements the metrics.Sink interface and creates instruments
// via the configured MeterProvider.
package otelmetrics
