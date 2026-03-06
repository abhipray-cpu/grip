// Package supervisor provides retry, restart, and escalation policies for GRIP
// execution pipelines.
//
// The Supervisor orchestrates execution using configurable policies. It never
// executes user code directly — it delegates to an Executor and applies
// retry/restart/escalation logic based on the result.
//
// # Policies
//
//   - RetryPolicy: max attempts, backoff duration, jitter
//   - DeadlinePolicy: timeout per execution
//   - AdmissionPolicy: max concurrency
//   - EscalationPolicy: escalate-on-panic, escalate-on-retry-exhausted
//
// # Hooks
//
// The hook system provides callbacks at each lifecycle stage:
//
//   - OnStart: called before execution begins
//   - OnSuccess: called after successful execution
//   - OnFailure: called after failed execution
//   - OnRetry: called before each retry attempt
//   - OnGiveUp: called when all retries are exhausted
//
// Each hook is wrapped in recover() to prevent callback panics from
// crashing the pipeline.
package supervisor
