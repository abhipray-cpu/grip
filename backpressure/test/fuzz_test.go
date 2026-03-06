package backpressuretest

import (
	"context"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/backpressure"
)

func FuzzController_AcquireRelease(f *testing.F) {
	f.Add(int(backpressure.PolicyHardReject), 1)
	f.Add(int(backpressure.PolicyQueue), 2)
	f.Add(int(backpressure.PolicySoftAllow), 3)
	f.Add(int(backpressure.PolicySoftAllowWithSignal), 4)

	f.Fuzz(func(t *testing.T, policyInt int, capacity int) {
		if capacity < 0 || capacity > 10 {
			return
		}

		policy := backpressure.Policy(policyInt)
		queue := backpressure.NewQueue()
		limiter := backpressure.NewLimiter(capacity)

		ctrl := backpressure.NewController(policy, queue, limiter)

		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()

		acquired, err := ctrl.Acquire(ctx)

		// Invariants
		if acquired {
			ctrl.Release(true)
		}

		// No panic, no hang is success
		_ = err
	})
}
