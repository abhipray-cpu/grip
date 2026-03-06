package unary

import (
	"context"

	"github.com/abhipray-cpu/grip/core"
	istream "github.com/abhipray-cpu/grip/internal/stream"
	"github.com/abhipray-cpu/grip/supervisor"
)

type Unary struct {
	supervisor *supervisor.Supervisor
}

func New(opts ...Option) *Unary {
	o := applyOptions(opts...)

	validateOptions(o)

	// Use pipeline factory to create admission → executor → supervisor
	pipeline := istream.NewPipeline(&istream.PipelineConfig{
		AdmissionLimiter: o.AdmissionLimiter,
		SupervisorPolicy: o.SupervisorPolicy,
		Shutdown:         o.Shutdown,
		SupervisorHooks:  bindMetricsSink(o.MetricsSink),
		MetricsSink:      o.MetricsSink,
	})

	return &Unary{supervisor: pipeline.Supervisor}
}

func (u *Unary) Execute(
	ctx context.Context,
	exec core.Execution,
	fn func(context.Context) error,
) error {
	res := u.supervisor.Run(ctx, exec, fn)
	return res.Err
}
