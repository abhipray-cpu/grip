package otel

import "go.opentelemetry.io/otel/metric"

type Options struct {
	// Meter used to create OTEL instruments
	Meter metric.Meter

	// Metric namespace (e.g. "grip")
	Namespace string
}

type Option func(*Options)

func WithMeter(m metric.Meter) Option {
	return func(o *Options) {
		o.Meter = m
	}
}

func WithNamespace(ns string) Option {
	return func(o *Options) {
		o.Namespace = ns
	}
}
