package otel

import (
	"context"
	"reflect"
	"strconv"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"github.com/abhipray-cpu/grip/supervisor"
)

/*
=================================================
 Helpers
=================================================
*/

func setupMeter(t *testing.T) (*sdkmetric.MeterProvider, *sdkmetric.ManualReader) {
	t.Helper()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
	)

	return provider, reader
}

func collect(
	t *testing.T,
	reader *sdkmetric.ManualReader,
) metricdata.ResourceMetrics {
	t.Helper()

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatalf("collect failed: %v", err)
	}
	return rm
}

func findCounter(
	t *testing.T,
	rm metricdata.ResourceMetrics,
	name string,
) metricdata.Sum[int64] {
	t.Helper()

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == name {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok {
					t.Fatalf("metric %s is not a counter", name)
				}
				return sum
			}
		}
	}

	t.Fatalf("metric %s not found", name)
	return metricdata.Sum[int64]{}
}

// attrsToMap converts attribute.Set → map[string]string
// Handles typed OTel attributes correctly.
func attrsToMap(set attribute.Set) map[string]string {
	out := make(map[string]string)

	for _, kv := range set.ToSlice() {
		switch kv.Value.Type() {
		case attribute.STRING:
			out[string(kv.Key)] = kv.Value.AsString()
		case attribute.INT64:
			out[string(kv.Key)] = strconv.FormatInt(kv.Value.AsInt64(), 10)
		case attribute.BOOL:
			out[string(kv.Key)] = strconv.FormatBool(kv.Value.AsBool())
		case attribute.FLOAT64:
			out[string(kv.Key)] = strconv.FormatFloat(
				kv.Value.AsFloat64(), 'f', -1, 64,
			)
		default:
			out[string(kv.Key)] = kv.Value.Emit()
		}
	}

	return out
}

/*
=================================================
 Tests
=================================================
*/

func TestOTELSink_SupervisorLifecycle(t *testing.T) {
	provider, reader := setupMeter(t)
	meter := provider.Meter("test")

	sink, err := New(meter)
	if err != nil {
		t.Fatalf("failed to create sink: %v", err)
	}

	ctx := context.Background()

	sink.SupervisorStart(ctx)
	sink.SupervisorSuccess(ctx)
	sink.SupervisorFailure(ctx, supervisor.FailureErr)
	sink.SupervisorRetry(ctx, 3)
	sink.SupervisorGiveUp(ctx, supervisor.FailurePanic)

	rm := collect(t, reader)

	tests := []struct {
		name      string
		expectSum int64
	}{
		{"supervisor.start", 1},
		{"supervisor.success", 1},
		{"supervisor.failure", 1},
		{"supervisor.retry", 1},
		{"supervisor.give_up", 1},
	}

	for _, tt := range tests {
		sum := findCounter(t, rm, tt.name)
		if sum.DataPoints[0].Value != tt.expectSum {
			t.Fatalf(
				"%s expected %d got %d",
				tt.name,
				tt.expectSum,
				sum.DataPoints[0].Value,
			)
		}
	}
}

func TestOTELSink_FailureAttributes(t *testing.T) {
	provider, reader := setupMeter(t)
	meter := provider.Meter("test")

	sink, err := New(meter)
	if err != nil {
		t.Fatalf("failed to create sink: %v", err)
	}

	ctx := context.Background()
	sink.SupervisorFailure(ctx, supervisor.FailureCancelled)

	rm := collect(t, reader)
	sum := findCounter(t, rm, "supervisor.failure")

	if len(sum.DataPoints) != 1 {
		t.Fatalf("expected 1 datapoint, got %d", len(sum.DataPoints))
	}

	got := attrsToMap(sum.DataPoints[0].Attributes)
	want := map[string]string{
		"failure_kind": "cancelled",
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("attributes mismatch: got=%v want=%v", got, want)
	}
}

func TestOTELSink_RetryAttemptAttribute(t *testing.T) {
	provider, reader := setupMeter(t)
	meter := provider.Meter("test")

	sink, err := New(meter)
	if err != nil {
		t.Fatalf("failed to create sink: %v", err)
	}

	ctx := context.Background()
	sink.SupervisorRetry(ctx, 7)

	rm := collect(t, reader)
	sum := findCounter(t, rm, "supervisor.retry")

	got := attrsToMap(sum.DataPoints[0].Attributes)
	want := map[string]string{
		"attempt": "7",
	}

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("attributes mismatch: got=%v want=%v", got, want)
	}
}
