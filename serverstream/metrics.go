package serverstream

import (
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

// bindMetricsSink converts a metrics sink into supervisor hooks.
// This keeps metrics wiring consistent with unary execution.
func bindMetricsSink(s metrics.Sink) supervisor.Hooks {
	return metrics.BindSupervisorHooks(s)
}
