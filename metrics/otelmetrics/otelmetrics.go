package otelmetrics

import (
	"go.opentelemetry.io/otel/metric"

	otel "github.com/abhipray-cpu/grip/internal/metrics/otel"
)

// Sink is a metrics sink that records supervisor events as OpenTelemetry counters.
type Sink = otel.Sink

// Options configures the OpenTelemetry metrics sink.
type Options = otel.Options

// Option is a functional option for the OpenTelemetry sink.
type Option = otel.Option

// New creates a new OpenTelemetry metrics sink using the provided meter.
func New(meter metric.Meter) (*Sink, error) {
	return otel.New(meter)
}

// WithMeter sets the OpenTelemetry meter.
var WithMeter = otel.WithMeter

// WithNamespace sets the metric namespace prefix.
var WithNamespace = otel.WithNamespace
