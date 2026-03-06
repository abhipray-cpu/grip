package prommetrics

import prom "github.com/abhipray-cpu/grip/internal/metrics/prometheus"

// Sink is a metrics sink that records supervisor events as Prometheus counters.
type Sink = prom.Sink

// Options configures the Prometheus metrics sink.
type Options = prom.Options

// New creates a new Prometheus metrics sink.
func New(opts Options) *Sink {
	return prom.New(opts)
}

// DefaultOptions returns default Prometheus options.
//
// Defaults:
//   - Registry: prometheus.DefaultRegisterer
//   - Namespace: "grip"
//   - Subsystem: "supervisor"
func DefaultOptions() Options {
	return prom.DefaultOptions()
}
