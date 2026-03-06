package supervisortest

import (
	"context"
	"errors"
	"testing"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/execution"
	"github.com/abhipray-cpu/grip/supervisor"
)

func FuzzSupervisor_Run(f *testing.F) {
	// Seed corpus
	f.Add(true, false, false)
	f.Add(false, true, false)
	f.Add(false, false, true)

	f.Fuzz(func(
		t *testing.T,
		success bool,
		panicFail bool,
		cancel bool,
	) {
		runner := &fakeRunner{
			results: []execution.Result{
				func() execution.Result {
					switch {
					case success:
						return execution.Result{Completed: true}
					case panicFail:
						return execution.Result{Completed: false, Kind: 6} // KindPanic
					case cancel:
						return execution.Result{
							Completed:    false,
							CancelSource: core.SourceClientCancel,
						}
					default:
						return execution.Result{
							Completed: false,
							Err:       errors.New("fail"),
						}
					}
				}(),
			},
		}

		policy := supervisor.DefaultSupervisorPolicy()
		policy.Retry.MaxRetries = 2
		policy.Retry.RetryOnError = true

		s := supervisor.NewSupervisor(runner, policy, supervisor.Hooks{})

		ctx := context.Background()
		_ = s.Run(ctx, core.Execution{Ctx: ctx}, func(context.Context) error {
			return nil
		})
	})
}
