package prometheus

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/abhipray-cpu/grip/supervisor"
)

/*
=================================================
 Helpers
=================================================
*/

func gatherMetric(
	t *testing.T,
	reg *prometheus.Registry,
	name string,
) *dto.MetricFamily {
	t.Helper()

	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather failed: %v", err)
	}

	for _, mf := range mfs {
		if mf.GetName() == name {
			return mf
		}
	}

	t.Fatalf("metric %q not found", name)
	return nil
}

func counterValue(mf *dto.MetricFamily, labels map[string]string) float64 {
	for _, m := range mf.Metric {
		match := true
		for _, lp := range m.Label {
			if labels[lp.GetName()] != lp.GetValue() {
				match = false
				break
			}
		}
		if match && m.Counter != nil {
			return m.Counter.GetValue()
		}
	}
	return 0
}

/*
=================================================
 Tests
=================================================
*/

func TestPrometheusSink_SupervisorLifecycle(t *testing.T) {
	reg := prometheus.NewRegistry()

	sink := New(Options{
		Registry:  reg,
		Namespace: "grip",
		Subsystem: "supervisor",
	})

	ctx := context.Background()

	// Act
	sink.SupervisorStart(ctx)
	sink.SupervisorSuccess(ctx)
	sink.SupervisorFailure(ctx, supervisor.FailureErr)
	sink.SupervisorRetry(ctx, 2)
	sink.SupervisorGiveUp(ctx, supervisor.FailurePanic)

	// Assert
	tests := []struct {
		metric string
		labels map[string]string
		want   float64
	}{
		{"grip_supervisor_supervisor_start_total", nil, 1},
		{"grip_supervisor_supervisor_success_total", nil, 1},
		{
			"grip_supervisor_supervisor_failure_total",
			map[string]string{"failure_kind": "error"},
			1,
		},
		{
			"grip_supervisor_supervisor_retry_total",
			map[string]string{"attempt": "2"},
			1,
		},
		{
			"grip_supervisor_supervisor_give_up_total",
			map[string]string{"failure_kind": "panic"},
			1,
		},
	}

	for _, tt := range tests {
		mf := gatherMetric(t, reg, tt.metric)
		got := counterValue(mf, tt.labels)
		if got != tt.want {
			t.Fatalf(
				"%s labels=%v expected=%v got=%v",
				tt.metric,
				tt.labels,
				tt.want,
				got,
			)
		}
	}
}
