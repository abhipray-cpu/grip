package execution

import (
	"context"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
)

func FuzzExecutor_Execute(f *testing.F) {
	// Seed cases
	f.Add(int(core.AdmissionSoftAllow), int(core.DeadlineIgnoreAfterAdmission), false)
	f.Add(int(core.AdmissionSoftAllowWithSignal), int(core.DeadlineAfterAdmission), true)
	f.Add(int(core.AdmissionHardReject), int(core.DeadlineBeforeAdmission), false)

	f.Fuzz(func(t *testing.T,
		admissionMode int,
		deadlinePolicy int,
		panicFn bool,
	) {
		mode := core.AdmissionMode(admissionMode % 3)
		policy := core.DeadlinePolicy(deadlinePolicy % 3)

		ctrl := admission.NewController(admission.NewLimiter(1))
		exec := NewExecutor(ctrl, newTestShutdown())

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
		defer cancel()

		_ = exec.Execute(core.Execution{
			Ctx: ctx,
			Guarantees: core.ExecutionGuarantees{
				AdmissionMode:  mode,
				DeadlinePolicy: policy,
			},
		}, func(ctx context.Context) error {
			if panicFn {
				panic("fuzz panic")
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
				return nil
			}
		})
	})
}
