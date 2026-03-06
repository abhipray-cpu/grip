package execution

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
)

func TestExecutor_Amplifier(t *testing.T) {
	const capacity = 4
	const iterations = 1000

	ctrl := admission.NewController(admission.NewLimiter(capacity))
	exec := NewExecutor(ctrl, newTestShutdown())

	var inflight atomic.Int32
	var max atomic.Int32

	for i := 0; i < iterations; i++ {
		exec.Execute(core.Execution{
			Ctx: context.Background(),
			Guarantees: core.ExecutionGuarantees{
				AdmissionMode: core.AdmissionSoftAllow,
			},
		}, func(ctx context.Context) error {
			n := inflight.Add(1)
			defer inflight.Add(-1)

			for {
				m := max.Load()
				if n <= m || max.CompareAndSwap(m, n) {
					break
				}
			}

			time.Sleep(1 * time.Millisecond)
			return nil
		})
	}

	if max.Load() > capacity {
		t.Fatalf("capacity invariant broken: %d > %d", max.Load(), capacity)
	}
}
