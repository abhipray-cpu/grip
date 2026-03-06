// Package prommetrics provides a Prometheus metrics sink for GRIP supervisor events.
//
// It records counters for execution starts, successes, failures, retries,
// and give-ups, automatically labeled for Prometheus scraping.
//
// # Usage
//
//	sink := prommetrics.New(prommetrics.DefaultOptions())
//	handler := unary.New(unary.WithMetricsSink(sink))
//
// The sink implements the metrics.Sink interface and registers its
// collectors with the default Prometheus registry.
package prommetrics
