// Package unary provides a production-ready execution pipeline for gRPC unary RPCs.
//
// It wraps user handlers with admission control, panic recovery, deadline
// enforcement, retry/restart supervision, and error classification — all
// configured through functional options.
//
// # Quick Start
//
//	handler := unary.New(
//	    unary.WithAdmissionLimit(100),
//	)
//	server := grpc.NewServer(
//	    grpc.UnaryInterceptor(handler.UnaryServerInterceptor()),
//	)
//
// # Features
//
//   - Automatic panic recovery with stack trace preservation
//   - Configurable admission control (concurrency limiting)
//   - Supervisor retry/restart/escalation policies
//   - Deadline enforcement (before-admission, after-admission, ignore)
//   - Prometheus and OpenTelemetry metrics via WithMetricsSink
//   - Graceful shutdown coordination via WithShutdown
//   - Consistent gRPC error code mapping
package unary
