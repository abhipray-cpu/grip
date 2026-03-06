// Package streaming provides public types for stream processing.
//
// This package re-exports streaming types (Handler, Message, OrderingPolicy)
// from internal packages, making them available for users who need to
// customize stream behavior.
//
// OrderingPolicy options:
//   - OrderingNone:      Maximum throughput, no ordering
//   - OrderingFIFO:      Global sequential ordering
//   - OrderingKeyedFIFO: Per-key sequential, cross-key parallel (recommended)
package streaming
