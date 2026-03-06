package metrics

import (
	"context"

	"github.com/abhipray-cpu/grip/supervisor"
)

/*
=================================================

	No-op Sink

=================================================

NoopSink is the default metrics implementation.

Used when:
- Metrics disabled
- Unit tests
- Library consumers that don’t care about metrics
*/
type NoopSink struct{}

func Noop() Sink {
	return NoopSink{}
}

func (NoopSink) SupervisorStart(context.Context) {}

func (NoopSink) SupervisorSuccess(context.Context) {}

func (NoopSink) SupervisorFailure(context.Context, supervisor.FailureKind) {}

func (NoopSink) SupervisorRetry(context.Context, int) {}

func (NoopSink) SupervisorGiveUp(context.Context, supervisor.FailureKind) {}
