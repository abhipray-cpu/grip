package prometheus

import (
	"context"
	"strconv"

	"github.com/abhipray-cpu/grip/supervisor"
)

type Sink struct {
	m *promMetrics
}

func New(opts Options) *Sink {
	m := newMetrics(opts.Registry, opts.Namespace, opts.Subsystem)
	return &Sink{m: m}
}

func (s *Sink) SupervisorStart(context.Context) {
	s.m.supervisorStart.Inc()
}

func (s *Sink) SupervisorSuccess(context.Context) {
	s.m.supervisorSuccess.Inc()
}

func (s *Sink) SupervisorFailure(
	_ context.Context,
	kind supervisor.FailureKind,
) {
	s.m.supervisorFailure.
		WithLabelValues(failureKindString(kind)).
		Inc()
}

func (s *Sink) SupervisorRetry(
	_ context.Context,
	attempt int,
) {
	s.m.supervisorRetry.
		WithLabelValues(strconv.Itoa(attempt)).
		Inc()
}

func (s *Sink) SupervisorGiveUp(
	_ context.Context,
	kind supervisor.FailureKind,
) {
	s.m.supervisorGiveUp.
		WithLabelValues(failureKindString(kind)).
		Inc()
}
func failureKindString(k supervisor.FailureKind) string {
	switch k {
	case supervisor.FailureErr:
		return "error"
	case supervisor.FailurePanic:
		return "panic"
	case supervisor.FailureCancelled:
		return "cancelled"
	case supervisor.FailureShutdown:
		return "shutdown"
	default:
		return "unknown"
	}
}
