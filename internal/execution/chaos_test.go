package execution

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/admission"
)

func TestExecutor_Chaos(t *testing.T) {
	const workers = 100

	ctrl := admission.NewController(admission.NewLimiter(5))
	shutdown := newTestShutdown()
	exec := NewExecutor(ctrl, shutdown)

	var wg sync.WaitGroup
	wg.Add(workers)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()

			parent, cancel := context.WithCancel(context.Background())
			defer cancel()

			// Random chaos
			go func() {
				switch rand.Intn(3) {
				case 0:
					time.Sleep(time.Duration(rand.Intn(5)) * time.Millisecond)
					cancel()
				case 1:
					time.Sleep(time.Duration(rand.Intn(5)) * time.Millisecond)
					shutdown.BeginShutdown()
				}
			}()

			exec.Execute(core.Execution{
				Ctx: parent,
				Guarantees: core.ExecutionGuarantees{
					AdmissionMode:  core.AdmissionSoftAllow,
					DeadlinePolicy: core.DeadlineAfterAdmission,
				},
			}, func(ctx context.Context) error {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Millisecond):
					return nil
				}
			})
		}()
	}

	wg.Wait()
}
