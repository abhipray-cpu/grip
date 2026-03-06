package core

import "context"

// ============================
// Execution Unit
// ============================

// Execution represents a single logical unit of work.
// This may correspond to:
// - a unary RPC
// - a streaming message
// - a batch element
type Execution struct {
	Ctx        context.Context
	Guarantees ExecutionGuarantees
}

// ============================
// Executor Contract
// ============================

// Executor is the only component allowed to run user code.
//
// Responsibilities:
// - Enforce admission guarantees
// - Enforce cancellation precedence
// - Enforce deadline semantics
// - Enforce failure semantics
// - Ensure no goroutine leaks
//
// Executor must be deterministic and race-safe
type Executor interface {
	Execute(exec Execution, fn func(context.Context) error) error
}

// ============================
// Interceptor Contract
// ============================

// Interceptor allows observing and decorating execution.
//
// IMPORTANT:
// - Interceptors MUST NOT modify ExecutionGuarantees
// - Interceptors MUST NOT block indefinitely
// - Interceptors MUST BE idempotent
//
// Interceptors may:
// - record metrics
// - add tracing
// - log execution
type Interceptor interface {
	Before(exec Execution)
	After(exec Execution, err error)
}

// ============================
// Admission Controller
// ============================

// AdmissionController decides whether an execution may proceed.
//
// Admission happens BEFORE execution begins and may be influenced
// by backpressure, concurrency limits, or system health.
type AdmissionController interface {
	Admit(exec Execution) error
}

// ============================
// Shutdown Coordination
// ============================

// ShutdownCoordinator coordinates graceful shutdown.
//
// Guarantees:
// - Shutdown is idempotent
// - Shutdown is race-free
// - Shutdown honors CancellationPrecedence
type ShutdownCoordinator interface {
	BeginShutdown()
	Done() <-chan struct{}
}
