// Package core provides shared types and contracts used across all GRIP packages.
//
// It defines the fundamental building blocks:
//
//   - AdmissionMode: controls behavior when capacity is exhausted
//     (HardReject, SoftAllow, SoftAllowWithSignal)
//   - DeadlinePolicy: controls when deadlines are enforced
//     (BeforeAdmission, AfterAdmission, Ignore)
//   - Execution: carries per-request metadata through the pipeline
//   - ExecutionGuarantees: specifies ordering and delivery semantics
//   - ShutdownCoordinator: interface for graceful shutdown coordination
//
// Core types are designed to be lightweight value types with no external
// dependencies, ensuring they can be imported by any GRIP package without
// creating circular dependencies.
package core
