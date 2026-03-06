// Package lifecycle provides graceful shutdown coordination for GRIP components.
//
// It exposes the Shutdown coordinator which supports:
//
//   - Idempotent shutdown initiation
//   - LIFO hook execution (last registered, first executed)
//   - Shutdown reason tracking
//   - Context-based cancellation propagation
//
// # Usage
//
//	sd := lifecycle.NewShutdown()
//	sd.Register(func() { server.GracefulStop() })
//	sd.Register(func() { db.Close() })
//
//	// Later, during shutdown:
//	sd.Shutdown("SIGTERM received")
//	// Hooks execute in reverse order: db.Close() then server.GracefulStop()
//
// The Shutdown coordinator is thread-safe and can be shared across
// multiple GRIP pipelines.
package lifecycle
