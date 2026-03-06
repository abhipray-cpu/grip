package lifecycle

import "github.com/abhipray-cpu/grip/internal/lifecycle"

// Shutdown coordinates graceful shutdown of GRIP components.
//
// It implements core.ShutdownCoordinator and provides:
//   - Idempotent shutdown initiation
//   - LIFO hook execution
//   - Shutdown reason tracking
//   - Context-based cancellation propagation
type Shutdown = lifecycle.Shutdown

// ShutdownHook is a function called during shutdown.
// Hooks are executed in LIFO order.
type ShutdownHook = lifecycle.ShutdownHook

// NewShutdown creates a new shutdown coordinator.
//
// The returned coordinator is ready to use and can be shared
// across multiple GRIP components:
//
//	sd := lifecycle.NewShutdown()
//	u := unary.New(unary.WithShutdown(sd))
//	s := serverstream.New(serverstream.WithShutdown(sd))
func NewShutdown() *Shutdown {
	return lifecycle.NewShutdown()
}
