package supervisortest

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/execution"
	"github.com/abhipray-cpu/grip/supervisor"
)

func TestSupervisor_Chaos(t *testing.T) {
	const workers = 50

	var wg sync.WaitGroup
	wg.Add(workers)

	runner := &fakeRunner{
		results: []execution.Result{
			{Completed: false, Err: errors.New("fail")},
			{Completed: false, Err: errors.New("fail")},
			{Completed: true},
		},
	}

	policy := supervisor.DefaultSupervisorPolicy()
	policy.Retry.MaxRetries = 3
	policy.Retry.RetryOnError = true
	policy.Escalation.EscalateOnRetryExhausted = false

	hooks := supervisor.Hooks{
		OnStart: func(context.Context) {
			time.Sleep(time.Microsecond)
		},
		OnRetry: func(context.Context, int) {
			time.Sleep(time.Microsecond)
		},
		OnFailure: func(context.Context, supervisor.FailureKind) {
			time.Sleep(time.Microsecond)
		},
	}
	s := supervisor.NewSupervisor(runner, policy, hooks)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()

			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()

			_ = s.Run(
				ctx,
				core.Execution{Ctx: ctx},
				func(context.Context) error {
					time.Sleep(time.Millisecond)
					return nil
				},
			)
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("chaos test deadlocked")
	}
}
