package otel

import (
	"github.com/abhipray-cpu/grip/supervisor"
)

func failureKindLabel(kind supervisor.FailureKind) string {
	switch kind {
	case supervisor.FailureSuccess:
		return "success"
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
