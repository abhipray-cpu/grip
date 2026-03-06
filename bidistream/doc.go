// Package bidistream provides an execution pipeline for gRPC bidirectional-streaming RPCs.
//
// It implements a full session lifecycle with a state machine
// (Init → Open → ClientClosed → Draining → Closed) and supports half-close
// semantics, per-message ordering, backpressure, and concurrent send/receive.
//
// # Architecture
//
// The bidirectional stream pipeline consists of:
//
//   - Session: manages the overall stream lifecycle and state machine
//   - Receiver: handles inbound messages with ordering and admission
//   - Sender: handles outbound messages with flow control
//   - Engine: executes admitted messages with retry supervision
//
// # Features
//
//   - Full state machine with half-close semantics
//   - Per-key ordering (sequential within key, parallel across keys)
//   - Backpressure with configurable policies
//   - Automatic panic recovery per message
//   - Graceful shutdown with in-flight message draining
//   - Interceptor adapter for gRPC StreamServerInterceptor
package bidistream
