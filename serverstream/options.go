package serverstream

import (
	"fmt"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

// ============================
// Config
// ============================

// Config controls server-stream execution behavior.
// It mirrors unary configuration where possible.
type Config struct {
	AdmissionLimiter *admission.Limiter
	AdmissionMode    core.AdmissionMode
	Shutdown         core.ShutdownCoordinator
	SupervisorPolicy supervisor.SupervisorPolicy
	MetricsSink      metrics.Sink
	Name             string
}

type Option func(*Config)

// ============================
// Defaults
// ============================

func defaultConfig() *Config {
	return &Config{
		AdmissionLimiter: admission.NewLimiter(0), // soft-allow unlimited
		AdmissionMode:    core.AdmissionSoftAllow,
		Shutdown:         lifecycle.NewShutdown(),
		SupervisorPolicy: supervisor.SupervisorPolicy{},
		MetricsSink:      metrics.Noop(),
		Name:             "serverstream",
	}
}

// ============================
// Options
// ============================

// WithAdmissionLimiter sets a custom admission limiter.
//
// Prefer WithAdmissionLimit(n) for simple capacity configuration.
// Use this for advanced cases requiring a pre-built limiter:
//
//	import "github.com/abhipray-cpu/grip/admission"
//
//	serverstream.WithAdmissionLimiter(admission.NewLimiter(100))
func WithAdmissionLimiter(l *admission.Limiter) Option {
	return func(c *Config) {
		c.AdmissionLimiter = l
	}
}

// WithAdmissionLimit sets the maximum number of concurrent executions.
//
// This is the recommended way to configure admission control.
// No internal imports required.
//
//	serverstream.New(serverstream.WithAdmissionLimit(100))  // max 100 concurrent
//	serverstream.New(serverstream.WithAdmissionLimit(-1))   // unlimited
//	serverstream.New(serverstream.WithAdmissionLimit(0))    // reject all
func WithAdmissionLimit(n int) Option {
	return func(c *Config) {
		c.AdmissionLimiter = admission.NewLimiter(n)
	}
}

func WithAdmissionMode(m core.AdmissionMode) Option {
	return func(c *Config) {
		c.AdmissionMode = m
	}
}

func WithShutdown(s core.ShutdownCoordinator) Option {
	return func(c *Config) {
		c.Shutdown = s
	}
}

func WithSupervisorPolicy(p supervisor.SupervisorPolicy) Option {
	return func(c *Config) {
		c.SupervisorPolicy = p
	}
}

// WithMetricsSink sets a custom metrics sink.
//
// The sink must implement the metrics.Sink interface.
// Use the public packages for built-in implementations:
//
//	import "github.com/abhipray-cpu/grip/metrics"
//	import "github.com/abhipray-cpu/grip/metrics/prommetrics"
//
//	serverstream.WithMetricsSink(metrics.Noop())
//	serverstream.WithMetricsSink(prommetrics.New(prommetrics.DefaultOptions()))
func WithMetricsSink(s metrics.Sink) Option {
	return func(c *Config) {
		c.MetricsSink = s
	}
}

func WithName(name string) Option {
	return func(c *Config) {
		c.Name = name
	}
}

// ============================
// Validation
// ============================

func validateConfig(c *Config) {
	if c.Shutdown == nil {
		panic("serverstream: Shutdown must not be nil")
	}
	if c.AdmissionLimiter == nil {
		panic("serverstream: AdmissionLimiter must not be nil")
	}
	if c.MetricsSink == nil {
		panic("serverstream: MetricsSink must not be nil")
	}
}

// ============================
// Builder
// ============================

// BuildConfig creates a validated Config from functional options.
// It starts from sensible defaults and applies options in order.
func BuildConfig(opts ...Option) *Config {
	cfg := defaultConfig()
	for _, opt := range opts {
		opt(cfg)
	}
	validateConfig(cfg)
	return cfg
}

// buildConfig is an internal alias for backward compatibility with tests.
var buildConfig = BuildConfig

// New creates a new server stream Engine with functional options.
// This is the recommended constructor for external consumers.
//
//	engine := serverstream.New(
//	    serverstream.WithSupervisorPolicy(policy),
//	)
func New(opts ...Option) *Engine {
	return NewEngine(BuildConfig(opts...))
}

// ============================
// Debug
// ============================

func (c *Config) String() string {
	return fmt.Sprintf("ServerStreamConfig{name=%s}", c.Name)
}
