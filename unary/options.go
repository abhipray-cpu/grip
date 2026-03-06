package unary

import (
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

// Options holds the configuration for a unary handler.
//
// External consumers should use the With* option functions instead
// of constructing this struct directly, since some fields use internal types.
type Options struct {
	// Core
	SupervisorPolicy supervisor.SupervisorPolicy
	MetricsSink      metrics.Sink
	Shutdown         *lifecycle.Shutdown

	// Admission (fast gate)
	AdmissionLimiter *admission.Limiter

	// Defaults
	DefaultDeadline time.Duration
}

func DefaultOptions() Options {
	return Options{
		SupervisorPolicy: supervisor.DefaultSupervisorPolicy(),
		MetricsSink:      metrics.Noop(),
		Shutdown:         lifecycle.NewShutdown(),
		AdmissionLimiter: admission.NewLimiter(-1), // unlimited
		DefaultDeadline:  0,
	}
}

type Option func(*Options)

func WithSupervisorPolicy(p supervisor.SupervisorPolicy) Option {
	return func(o *Options) { o.SupervisorPolicy = p }
}

// WithMetricsSink sets a custom metrics sink.
//
// The sink must implement the metrics.Sink interface.
// Use the public packages for built-in implementations:
//
//	import "github.com/abhipray-cpu/grip/metrics"
//	import "github.com/abhipray-cpu/grip/metrics/prommetrics"
//
//	unary.WithMetricsSink(metrics.Noop())
//	unary.WithMetricsSink(prommetrics.New(prommetrics.DefaultOptions()))
func WithMetricsSink(s metrics.Sink) Option {
	return func(o *Options) { o.MetricsSink = s }
}

// WithShutdown sets a custom shutdown coordinator.
//
// Use the public lifecycle package:
//
//	import "github.com/abhipray-cpu/grip/lifecycle"
//
//	sd := lifecycle.NewShutdown()
//	unary.WithShutdown(sd)
func WithShutdown(s *lifecycle.Shutdown) Option {
	return func(o *Options) { o.Shutdown = s }
}

// WithAdmissionLimiter sets a custom admission limiter.
//
// Prefer WithAdmissionLimit(n) for simple capacity configuration.
// Use this for advanced cases requiring a pre-built limiter:
//
//	import "github.com/abhipray-cpu/grip/admission"
//
//	unary.WithAdmissionLimiter(admission.NewLimiter(100))
func WithAdmissionLimiter(l *admission.Limiter) Option {
	return func(o *Options) { o.AdmissionLimiter = l }
}

// WithAdmissionLimit sets the maximum number of concurrent executions.
//
// This is the recommended way to configure admission control.
// No internal imports required.
//
//	unary.New(unary.WithAdmissionLimit(100))  // max 100 concurrent
//	unary.New(unary.WithAdmissionLimit(-1))   // unlimited (default)
//	unary.New(unary.WithAdmissionLimit(0))    // reject all
func WithAdmissionLimit(n int) Option {
	return func(o *Options) { o.AdmissionLimiter = admission.NewLimiter(n) }
}

// WithShutdownCoordinator sets a shutdown coordinator using the public interface.
//
// This accepts core.ShutdownCoordinator, which can be satisfied by
// lifecycle.NewShutdown() from the public lifecycle package.
//
// Note: internally the coordinator must be a *lifecycle.Shutdown.
// Use WithShutdown for type-safe usage.
func WithShutdownCoordinator(sc core.ShutdownCoordinator) Option {
	return func(o *Options) {
		if s, ok := sc.(*lifecycle.Shutdown); ok {
			o.Shutdown = s
		} else {
			panic("unary: ShutdownCoordinator must be a *lifecycle.Shutdown")
		}
	}
}

func WithDefaultDeadline(d time.Duration) Option {
	return func(o *Options) { o.DefaultDeadline = d }
}

func applyOptions(opts ...Option) Options {
	o := DefaultOptions()
	for _, opt := range opts {
		opt(&o)
	}
	return o
}

func validateOptions(o Options) {
	if o.Shutdown == nil {
		panic("unary: Shutdown must not be nil")
	}
	if o.AdmissionLimiter == nil {
		panic("unary: AdmissionLimiter must not be nil")
	}
	if o.MetricsSink == nil {
		panic("unary: MetricsSink must not be nil")
	}
}
