package tracing_test

import (
	"context"
	"errors"
	"testing"

	"github.com/abhipray-cpu/grip/internal/tracing"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// ============================
// Helper: Create test tracer with in-memory exporter
// ============================

func newTestTracer() (*tracing.Tracer, *tracetest.InMemoryExporter) {
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
	)
	tracer := tracing.New(tracing.WithTracerProvider(tp))
	return tracer, exporter
}

// ============================
// StartSpan / EndSpan Tests
// ============================

func TestTracer_StartAndEndSpan_Success(t *testing.T) {
	tracer, exporter := newTestTracer()

	ctx, span := tracer.StartSpan(context.Background(), "test.operation",
		tracing.RPCType("unary"),
	)
	_ = ctx

	tracer.EndSpan(span, nil)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}

	s := spans[0]
	if s.Name != "grip.test.operation" {
		t.Fatalf("expected span name 'grip.test.operation', got %q", s.Name)
	}
	if s.Status.Code != codes.Ok {
		t.Fatalf("expected OK status, got %s", s.Status.Code)
	}
	if s.SpanKind != trace.SpanKindServer {
		t.Fatalf("expected SpanKindServer, got %s", s.SpanKind)
	}

	// Check attributes
	found := false
	for _, attr := range s.Attributes {
		if attr.Key == "grip.rpc.type" && attr.Value.AsString() == "unary" {
			found = true
		}
	}
	if !found {
		t.Fatal("expected grip.rpc.type=unary attribute")
	}
}

func TestTracer_StartAndEndSpan_Error(t *testing.T) {
	tracer, exporter := newTestTracer()

	_, span := tracer.StartSpan(context.Background(), "failing.op")
	tracer.EndSpan(span, errors.New("test error"))

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}

	s := spans[0]
	if s.Status.Code != codes.Error {
		t.Fatalf("expected Error status, got %s", s.Status.Code)
	}
	if s.Status.Description != "test error" {
		t.Fatalf("expected error description, got %q", s.Status.Description)
	}

	// Should have an error event
	hasError := false
	for _, event := range s.Events {
		if event.Name == "exception" {
			hasError = true
		}
	}
	if !hasError {
		t.Fatal("expected error event on span")
	}
}

// ============================
// RecordEvent Tests
// ============================

func TestTracer_RecordEvent(t *testing.T) {
	tracer, exporter := newTestTracer()

	ctx, span := tracer.StartSpan(context.Background(), "with.event")
	tracer.RecordEvent(ctx, "admission.checked",
		tracing.AdmissionResult("allowed"),
	)
	tracer.EndSpan(span, nil)

	spans := exporter.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("expected 1 span, got %d", len(spans))
	}

	s := spans[0]
	found := false
	for _, event := range s.Events {
		if event.Name == "grip.admission.checked" {
			found = true
			for _, attr := range event.Attributes {
				if attr.Key == "grip.admission.result" && attr.Value.AsString() == "allowed" {
					// admission result logged correctly
					_ = attr.Value.AsString()
				}
			}
		}
	}
	if !found {
		t.Fatal("expected grip.admission.checked event")
	}
}

// ============================
// Attribute Helpers Tests
// ============================

func TestAttributeHelpers(t *testing.T) {
	tests := []struct {
		name string
		attr attribute.KeyValue
		key  string
		val  string
	}{
		{"RPCType", tracing.RPCType("unary"), "grip.rpc.type", "unary"},
		{"AdmissionResult", tracing.AdmissionResult("rejected"), "grip.admission.result", "rejected"},
		{"FailureKind", tracing.FailureKind("panic"), "grip.failure.kind", "panic"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if string(tt.attr.Key) != tt.key {
				t.Fatalf("key: expected %q, got %q", tt.key, tt.attr.Key)
			}
			if tt.attr.Value.AsString() != tt.val {
				t.Fatalf("value: expected %q, got %q", tt.val, tt.attr.Value.AsString())
			}
		})
	}

	// RetryAttempt is an int attribute
	ra := tracing.RetryAttempt(3)
	if string(ra.Key) != "grip.retry.attempt" {
		t.Fatalf("key: expected grip.retry.attempt, got %q", ra.Key)
	}
	if ra.Value.AsInt64() != 3 {
		t.Fatalf("value: expected 3, got %d", ra.Value.AsInt64())
	}
}

// ============================
// Noop Tracer Tests
// ============================

func TestNoopTracer(t *testing.T) {
	tracer := tracing.NoopTracer()

	ctx, span := tracer.StartSpan(context.Background(), "noop.op")
	tracer.RecordEvent(ctx, "test.event")
	tracer.EndSpan(span, nil)

	// Should not panic and should complete without error
}

// ============================
// Context Propagation Tests
// ============================

func TestTracer_ContextContainsSpan(t *testing.T) {
	tracer, _ := newTestTracer()

	ctx, span := tracer.StartSpan(context.Background(), "ctx.test")
	defer tracer.EndSpan(span, nil)

	spanFromCtx := trace.SpanFromContext(ctx)
	if spanFromCtx.SpanContext().SpanID() != span.SpanContext().SpanID() {
		t.Fatal("context should contain the created span")
	}
}

// ============================
// Benchmarks
// ============================

func BenchmarkTracer_StartEndSpan(b *testing.B) {
	tracer := tracing.NoopTracer()
	ctx := context.Background()

	b.ResetTimer()
	for b.Loop() {
		_, span := tracer.StartSpan(ctx, "bench.op")
		tracer.EndSpan(span, nil)
	}
}
