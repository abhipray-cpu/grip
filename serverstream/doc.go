// Package serverstream provides an execution pipeline for gRPC server-streaming RPCs.
//
// It wraps streaming handlers with admission control, panic recovery,
// supervision, metrics, and graceful shutdown — matching the unary pipeline
// but adapted for server-side streaming where the handler produces multiple
// responses via a stream.
//
// # Quick Start
//
//	engine := serverstream.New(
//	    serverstream.WithAdmissionLimit(100),
//	)
//	stream := serverstream.NewStream(ctx, grpcStream)
//	err := engine.Run(ctx, stream, core.AdmissionSoftAllow, handler)
//
// # Features
//
//   - Admission control with configurable concurrency limits
//   - Automatic panic recovery per stream
//   - Supervisor retry policies
//   - Prometheus and OpenTelemetry metrics
//   - Graceful shutdown coordination
package serverstream
