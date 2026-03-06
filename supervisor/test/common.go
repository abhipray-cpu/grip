package supervisortest

import (
	"context"
	"sync/atomic"

	"github.com/abhipray-cpu/grip/core"
	"github.com/abhipray-cpu/grip/internal/execution"
)

// fakeRunner is a test implementation of supervisor.ExecutorRunner.
//
// It returns predefined results in sequence, cycling back to success
// if the results list is exhausted.
type fakeRunner struct {
	calls   atomic.Int32
	results []execution.Result
}

// Execute returns the next result in the predefined sequence.
func (f *fakeRunner) Execute(
	exec core.Execution,
	fn func(context.Context) error,
) execution.Result {
	n := int(f.calls.Add(1)) - 1
	if n < len(f.results) {
		return f.results[n]
	}

	return execution.Result{Completed: true}
}
