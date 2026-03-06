// Package tracing provides OpenTelemetry trace integration for GRIP execution pipelines.
//
// The tracer creates spans for each execution, recording RPC type,
// admission decisions, supervisor lifecycle events, and error classification.
//
// Usage:
//
//	tracer := tracing.New()                          // uses global TracerProvider
//	tracer := tracing.New(tracing.WithTracerProvider(tp)) // custom provider
//
// Integration with GRIP pipelines:
//
//	u := unary.New(unary.WithTracer(tracer))
//
// Manual span management:
//
//	ctx, span := tracer.StartSpan(ctx, "my.operation",
//	    tracing.RPCType("unary"),
//	)
//	defer tracer.EndSpan(span, err)
package tracing

import (
	it "github.com/abhipray-cpu/grip/internal/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// Tracer wraps OpenTelemetry tracing for GRIP execution pipelines.
type Tracer = it.Tracer

// Option configures the tracer.
type Option = it.Option

// New creates a new GRIP tracer.
//
//	tracer := tracing.New()                                   // global provider
//	tracer := tracing.New(tracing.WithTracerProvider(tp))     // custom provider
func New(opts ...Option) *Tracer {
	return it.New(opts...)
}

// WithTracerProvider sets a custom TracerProvider.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return it.WithTracerProvider(tp)
}

// NoopTracer returns a tracer that does nothing.
var NoopTracer = it.NoopTracer

// Attribute helpers for GRIP spans.
var (
	// RPCType returns an attribute for the RPC type.
	RPCType = it.RPCType

	// AdmissionResult returns an attribute for the admission result.
	AdmissionResult = it.AdmissionResult

	// RetryAttempt returns an attribute for the retry attempt number.
	RetryAttempt = it.RetryAttempt

	// FailureKind returns an attribute for the failure kind.
	FailureKind = it.FailureKind
)

// Common attribute keys for GRIP spans.
var (
	AttrRPCType      = attribute.Key("grip.rpc.type")
	AttrAdmission    = attribute.Key("grip.admission.result")
	AttrRetryAttempt = attribute.Key("grip.retry.attempt")
	AttrFailureKind  = attribute.Key("grip.failure.kind")
)
