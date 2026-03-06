package unary

import (
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

func bindMetricsSink(s metrics.Sink) supervisor.Hooks {
	return metrics.BindSupervisorHooks(s)
}
