package stream

import (
	"context"
	"testing"
)

/*
===========================================================
 BENCHMARKS — Stream Engine + Ordering
===========================================================

Measures the overhead of:
  - FIFO ordering (semaphore-based admission)
  - Keyed ordering (per-key serialization)
  - Full stream engine (ordering → supervisor → handler)

Run:
  go test -bench=. -benchmem -count=5 ./internal/stream/
*/

// ---- Ordering ----

// BenchmarkFIFOOrdering_WaitRelease measures the cost of a
// FIFO ordering slot acquire + release (no concurrency limit).
func BenchmarkFIFOOrdering_WaitRelease(b *testing.B) {
	o := NewFIFOOrdering(0) // unlimited

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		release, err := o.Wait(ctx)
		if err != nil {
			b.Fatal(err)
		}
		release()
	}
}

// BenchmarkFIFOOrdering_Bounded measures FIFO ordering with
// a bounded concurrency limit (typical production setting).
func BenchmarkFIFOOrdering_Bounded(b *testing.B) {
	o := NewFIFOOrdering(100)

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		release, err := o.Wait(ctx)
		if err != nil {
			b.Fatal(err)
		}
		release()
	}
}

// BenchmarkKeyedOrdering_SingleKey measures keyed ordering
// with a single key (worst case — full serialization).
func BenchmarkKeyedOrdering_SingleKey(b *testing.B) {
	o := NewKeyedFIFOOrdering(0)

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		release, err := o.Wait(ctx, "key-1")
		if err != nil {
			b.Fatal(err)
		}
		release()
	}
}

// BenchmarkKeyedOrdering_ManyKeys measures keyed ordering
// with distinct keys (best case — maximum parallelism).
func BenchmarkKeyedOrdering_ManyKeys(b *testing.B) {
	o := NewKeyedFIFOOrdering(0)

	ctx := context.Background()
	keys := make([]string, 1000)
	for i := range keys {
		keys[i] = "key-" + string(rune('A'+i%26)) + string(rune('0'+i%10))
	}

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		release, err := o.Wait(ctx, keys[i%len(keys)])
		if err != nil {
			b.Fatal(err)
		}
		release()
	}
}

// ---- Full Engine ----

// BenchmarkEngine_NoopHandler measures the full stream engine
// (ordering → supervisor → handler) with a noop handler.
func BenchmarkEngine_NoopHandler(b *testing.B) {
	engine := NewEngine(
		NewFIFOOrdering(0),
		func(ctx context.Context, msg Message[int]) error {
			return nil
		},
	)

	ctx := context.Background()

	b.ResetTimer()
	b.ReportAllocs()

	for i := 0; i < b.N; i++ {
		_ = engine.Process(ctx, NewMessage(ctx, i, uint64(i)))
	}
}

// BenchmarkEngine_Parallel measures the stream engine under
// concurrent load (multiple goroutines submitting messages).
func BenchmarkEngine_Parallel(b *testing.B) {
	engine := NewEngine(
		NewFIFOOrdering(0),
		func(ctx context.Context, msg Message[int]) error {
			return nil
		},
	)

	b.ResetTimer()
	b.ReportAllocs()

	b.RunParallel(func(pb *testing.PB) {
		ctx := context.Background()
		i := 0
		for pb.Next() {
			_ = engine.Process(ctx, NewMessage(ctx, i, uint64(i)))
			i++
		}
	})
}
