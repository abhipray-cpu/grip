package serverstream

import (
	"context"

	"github.com/abhipray-cpu/grip/core"
	istream "github.com/abhipray-cpu/grip/internal/stream"
	"github.com/abhipray-cpu/grip/supervisor"
)

// Engine wires admission, execution and supervision
// for server-side streaming handlers.
//
// It mirrors the unary pipeline, except the handler
// produces multiple responses via a stream.
type Engine struct {
	supervisor *supervisor.Supervisor
	shutdown   core.ShutdownCoordinator
}

// NewEngine builds the server-stream execution pipeline.
func NewEngine(cfg *Config) *Engine {
	// Use pipeline factory to create admission → executor → supervisor
	pipeline := istream.NewPipeline(&istream.PipelineConfig{
		AdmissionLimiter: cfg.AdmissionLimiter,
		SupervisorPolicy: cfg.SupervisorPolicy,
		Shutdown:         cfg.Shutdown,
		SupervisorHooks:  bindMetricsSink(cfg.MetricsSink),
		MetricsSink:      cfg.MetricsSink,
	})

	return &Engine{
		supervisor: pipeline.Supervisor,
		shutdown:   cfg.Shutdown,
	}
}

// Run executes a server-stream handler under supervision.
//
// AdmissionMode is per-execution and supplied by the caller
// (typically the interceptor).
func (e *Engine) Run(
	ctx context.Context,
	stream *Stream,
	mode core.AdmissionMode,
	handler func(context.Context, *Stream) error,
) error {

	exec := core.Execution{
		Ctx: ctx,
		Guarantees: core.ExecutionGuarantees{
			AdmissionMode: mode,
		},
	}

	// Supervisor orchestrates retries / escalation.
	// Engine never invokes user code directly.
	res := e.supervisor.Run(ctx, exec, func(execCtx context.Context) error {
		return handler(execCtx, stream)
	})

	// Stream must always be closed once execution completes,
	// regardless of success or failure.
	stream.Close()

	if res.Err != nil {
		return istream.ErrorToGRPCStatus(ctx, res.Err).Err()
	}

	return nil
}
