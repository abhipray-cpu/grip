// Package tracing provides OpenTelemetry trace integration for GRIP.
//
// This package creates spans for gRPC handler execution and records
// events for admission, retry, and failure classification.
//
// Example:
//
//	tracer := tracing.New(tracing.Config{
//	    TracerProvider: otel.GetTracerProvider(),
//	    ServiceName:    "my-service",
//	})
package tracing
