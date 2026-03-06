package circuitbreaker_test

import (
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/internal/circuitbreaker"
)

func FuzzBreaker_Lifecycle(f *testing.F) {
	f.Add(3, 2, 50, 1, 20)
	f.Add(1, 1, 10, 1, 50)
	f.Add(10, 5, 100, 3, 10)

	f.Fuzz(func(t *testing.T, failThreshold, successThreshold, timeoutMs, halfOpenMax, operations int) {
		if failThreshold <= 0 || failThreshold > 100 {
			t.Skip()
		}
		if successThreshold <= 0 || successThreshold > 100 {
			t.Skip()
		}
		if timeoutMs <= 0 || timeoutMs > 1000 {
			t.Skip()
		}
		if halfOpenMax <= 0 || halfOpenMax > 10 {
			t.Skip()
		}
		if operations <= 0 || operations > 100 {
			t.Skip()
		}

		cb := circuitbreaker.NewBreaker(circuitbreaker.Config{
			FailureThreshold:    failThreshold,
			SuccessThreshold:    successThreshold,
			Timeout:             time.Duration(timeoutMs) * time.Millisecond,
			HalfOpenMaxRequests: halfOpenMax,
		})

		for i := 0; i < operations; i++ {
			err := cb.Allow()
			if err == nil {
				if i%3 == 0 {
					cb.RecordFailure()
				} else {
					cb.RecordSuccess()
				}
			}
		}

		// State should always be valid
		s := cb.State()
		if s != circuitbreaker.StateClosed && s != circuitbreaker.StateOpen && s != circuitbreaker.StateHalfOpen {
			t.Fatalf("invalid state: %d", s)
		}
	})
}
