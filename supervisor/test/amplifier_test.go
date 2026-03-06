package supervisortest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/execution"
	"github.com/abhipray-cpu/grip/supervisor"
)

func TestSupervisor_NoAmplification(t *testing.T) {
	var calls atomic.Int32

	runner := &fakeRunner{
		results: []execution.Result{
			{Completed: false, Err: errors.New("fail")},
			{Completed: false, Err: errors.New("fail")},
			{Completed: false, Err: errors.New("fail")},
			{Completed: true},
		},
	}

	policy := supervisor.DefaultSupervisorPolicy()
	policy.Retry.MaxRetries = 3
	policy.Retry.RetryOnError = true
	policy.Restart = supervisor.RestartOnFailure
	policy.Escalation.EscalateOnRetryExhausted = false

	hooks := supervisor.Hooks{
		OnStart: func(context.Context) {
			calls.Add(1)
		},
	}

	s := supervisor.NewSupervisor(runner, policy, hooks)

	_ = s.Run(
		context.Background(),
		core.Execution{Ctx: context.Background()},
		func(context.Context) error { return nil },
	)

	if calls.Load() > int32(policy.Retry.MaxRetries+2) {
		t.Fatalf(
			"execution amplified: calls=%d maxExpected=%d",
			calls.Load(),
			policy.Retry.MaxRetries+2,
		)
	}
}
