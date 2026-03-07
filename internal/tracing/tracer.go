package tracing

import (
	"context"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// ============================
// Tracer
// ============================

// Tracer wraps OpenTelemetry tracing for GRIP execution pipelines.
//
// It creates spans for each execution, recording:
//   - RPC type (unary, server-stream, client-stream, bidi-stream)
//   - Admission decisions
//   - Supervisor lifecycle events
//   - Error classification
type Tracer struct {
	tracer trace.Tracer
}

// Option configures the tracer.
type Option func(*Tracer)

// New creates a new GRIP tracer.
//
// If no TracerProvider is set, uses the global provider.
func New(opts ...Option) *Tracer {
	t := &Tracer{
		tracer: otel.Tracer("github.com/abhipray-cpu/grip"),
	}
	for _, opt := range opts {
		opt(t)
	}
	return t
}

// WithTracerProvider sets a custom TracerProvider.
func WithTracerProvider(tp trace.TracerProvider) Option {
	return func(t *Tracer) {
		t.tracer = tp.Tracer("github.com/abhipray-cpu/grip")
	}
}

// ============================
// Span Operations
// ============================

// StartSpan creates a new span for a GRIP execution.
//
// The returned context contains the span. Caller MUST call EndSpan
// when the execution completes.
func (t *Tracer) StartSpan(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	ctx, span := t.tracer.Start(ctx, "grip."+name,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(attrs...),
	)
	return ctx, span
}

// EndSpan ends a span, recording error status if present.
func (t *Tracer) EndSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	} else {
		span.SetStatus(codes.Ok, "")
	}
	span.End()
}

// RecordEvent adds an event to the current span.
func (t *Tracer) RecordEvent(ctx context.Context, name string, attrs ...attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	if span.IsRecording() {
		span.AddEvent("grip."+name, trace.WithAttributes(attrs...))
	}
}

// ============================
// Attribute Helpers
// ============================

// Common attribute keys for GRIP spans.
var (
	AttrRPCType      = attribute.Key("grip.rpc.type")
	AttrAdmission    = attribute.Key("grip.admission.result")
	AttrRetryAttempt = attribute.Key("grip.retry.attempt")
	AttrFailureKind  = attribute.Key("grip.failure.kind")
)

// RPCType returns an attribute for the RPC type.
func RPCType(rpcType string) attribute.KeyValue {
	return AttrRPCType.String(rpcType)
}

// AdmissionResult returns an attribute for the admission result.
func AdmissionResult(result string) attribute.KeyValue {
	return AttrAdmission.String(result)
}

// RetryAttempt returns an attribute for the retry attempt number.
func RetryAttempt(attempt int) attribute.KeyValue {
	return AttrRetryAttempt.Int(attempt)
}

// FailureKind returns an attribute for the failure kind.
func FailureKind(kind string) attribute.KeyValue {
	return AttrFailureKind.String(kind)
}

// ============================
// Noop Tracer
// ============================

// NoopTracer returns a tracer that does nothing.
// Useful for tests and when tracing is not configured.
func NoopTracer() *Tracer {
	return New(WithTracerProvider(noop.NewTracerProvider()))
}
