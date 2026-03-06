// Package admission provides public access to admission control primitives.
//
// Admission control limits the number of concurrent requests a gRPC service
// processes. When capacity is reached, new requests are either rejected,
// queued, or admitted with a backpressure signal.
//
// Most users do not need this package directly — use the WithAdmissionLimit(n)
// option on each RPC package instead. This package is for advanced use cases
// that need direct limiter access.
//
// Example:
//
//	limiter := admission.NewLimiter(100) // max 100 concurrent
//	u := unary.New(unary.WithAdmissionLimiter(limiter))
package admission
