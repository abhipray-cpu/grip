// Package clientstream provides an execution pipeline for gRPC client-streaming RPCs.
//
// It manages the lifecycle of client-initiated streams where the client sends
// multiple messages and the server responds once. The pipeline includes
// gate-based admission, per-message execution, ordering guarantees, and
// failure classification.
//
// # Architecture
//
// The client stream pipeline consists of three components:
//
//   - Receiver: accepts messages from the gRPC transport and assigns sequence numbers
//   - Gate: performs admission control (admit/reject decisions per message)
//   - Engine: executes admitted messages with retry supervision
//
// # Features
//
//   - Per-message admission control via Gate
//   - FIFO and keyed-FIFO ordering guarantees
//   - Automatic panic recovery per message
//   - Retry supervision with configurable policies
//   - Failure classification with gRPC status code mapping
package clientstream
