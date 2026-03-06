// Package backpressure provides queue-based backpressure control for GRIP
// streaming pipelines.
//
// It coordinates three components to manage load:
//
//   - Queue: bounded message buffer with configurable capacity
//   - Limiter: concurrency limiter for in-flight processing
//   - Policy: strategy for handling capacity exhaustion (hard reject,
//     soft allow, drop oldest)
//
// The Controller ties these together and exposes Acquire/Release semantics
// for stream engines to throttle message processing.
//
// # Usage
//
//	q := backpressure.NewQueue(1000)
//	l := backpressure.NewLimiter(100)
//	ctrl := backpressure.NewController(backpressure.PolicyHardReject, q, l)
//
//	if err := ctrl.Acquire(ctx); err != nil {
//	    // backpressure triggered
//	}
//	defer ctrl.Release()
package backpressure
