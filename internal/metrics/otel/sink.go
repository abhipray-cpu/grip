package otel

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

type Sink struct {
	inst instruments
}

func New(meter metric.Meter) (*Sink, error) {
	start, err := meter.Int64Counter("supervisor.start")
	if err != nil {
		return nil, err
	}

	success, err := meter.Int64Counter("supervisor.success")
	if err != nil {
		return nil, err
	}

	failure, err := meter.Int64Counter("supervisor.failure")
	if err != nil {
		return nil, err
	}

	retry, err := meter.Int64Counter("supervisor.retry")
	if err != nil {
		return nil, err
	}

	giveUp, err := meter.Int64Counter("supervisor.give_up")
	if err != nil {
		return nil, err
	}

	return &Sink{
		inst: instruments{
			supervisorStart:   start,
			supervisorSuccess: success,
			supervisorFailure: failure,
			supervisorRetry:   retry,
			supervisorGiveUp:  giveUp,
		},
	}, nil
}

func (s *Sink) SupervisorStart(ctx context.Context) {
	s.inst.supervisorStart.Add(ctx, 1)
}

func (s *Sink) SupervisorSuccess(ctx context.Context) {
	s.inst.supervisorSuccess.Add(ctx, 1)
}

func (s *Sink) SupervisorFailure(ctx context.Context, kind supervisor.FailureKind) {
	s.inst.supervisorFailure.Add(
		ctx,
		1,
		metric.WithAttributes(
			attribute.String("failure_kind", failureKindLabel(kind)),
		),
	)
}

func (s *Sink) SupervisorRetry(ctx context.Context, attempt int) {
	s.inst.supervisorRetry.Add(
		ctx,
		1,
		metric.WithAttributes(
			attribute.Int("attempt", attempt),
		),
	)
}

func (s *Sink) SupervisorGiveUp(ctx context.Context, kind supervisor.FailureKind) {
	s.inst.supervisorGiveUp.Add(
		ctx,
		1,
		metric.WithAttributes(
			attribute.String("failure_kind", failureKindLabel(kind)),
		),
	)
}

/*
=================================================
 Compile-time guarantee
=================================================
*/

var _ metrics.Sink = (*Sink)(nil)
