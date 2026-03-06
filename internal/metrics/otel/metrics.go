package otel

import "go.opentelemetry.io/otel/metric"

type instruments struct {
	supervisorStart   metric.Int64Counter
	supervisorSuccess metric.Int64Counter
	supervisorFailure metric.Int64Counter
	supervisorRetry   metric.Int64Counter
	supervisorGiveUp  metric.Int64Counter
}
