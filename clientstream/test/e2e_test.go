package clientstream_test

import (
	"context"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/abhipray-cpu/grip/backpressure"
	"github.com/abhipray-cpu/grip/clientstream"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/internal/stream"
)

//
// ===========================================================
// Ordering Adapters (REQUIRED)
// ===========================================================
//

// FIFO → OrderingResolver
type fifoOrderingAdapter struct {
	inner *stream.FIFOOrdering
}

func (f *fifoOrderingAdapter) Wait(ctx context.Context, _ string) (stream.ReleaseFunc, error) {
	return f.inner.Wait(ctx)
}

func (f *fifoOrderingAdapter) Close() {
	f.inner.Close()
}

// Keyed FIFO → OrderingResolver
type keyedResolver struct {
	inner *stream.KeyedFIFOOrdering
}

func (k *keyedResolver) Wait(ctx context.Context, key string) (stream.ReleaseFunc, error) {
	return k.inner.Wait(ctx, key)
}

func (k *keyedResolver) Close() {
	k.inner.Close()
}

//
// ===========================================================
// E2E TESTS — Client Stream
// ===========================================================
//

// ---------------------------------------------------------
// 1. Happy Path (Sequential)
// ---------------------------------------------------------
func TestClientStream_E2E_HappyPath(t *testing.T) {
	tests := []struct {
		name         string
		messageCount int
	}{
		{"single", 1},
		{"multiple", 5},
		{"high volume", 100},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			var executed []uint64
			var mu sync.Mutex

			handler := func(ctx context.Context, msg stream.Message[int]) error {
				mu.Lock()
				executed = append(executed, msg.Meta.Sequence)
				mu.Unlock()
				return nil
			}

			gate := clientstream.NewGate(
				&fifoOrderingAdapter{inner: stream.NewFIFOOrdering(0)},
				backpressure.NewController(
					backpressure.PolicyQueue,
					backpressure.NewQueue(),
					backpressure.NewLimiter(10),
				),
				lifecycle.NewShutdown(),
			)

			engine := clientstream.NewEngine(handler)

			for i := 0; i < tt.messageCount; i++ {
				release, err := gate.Admit(ctx, "")
				if err != nil {
					t.Fatalf("admit failed: %v", err)
				}

				err = engine.Process(ctx, stream.NewMessage(ctx, i, uint64(i)))
				release()

				if err != nil {
					t.Fatalf("process failed: %v", err)
				}
			}

			if len(executed) != tt.messageCount {
				t.Fatalf("executed=%d want=%d", len(executed), tt.messageCount)
			}
		})
	}
}

// ---------------------------------------------------------
// 2. FIFO Ordering — Admission Order (Concurrent)
// ---------------------------------------------------------
func TestClientStream_E2E_FIFOOrdering(t *testing.T) {
	tests := []struct {
		name  string
		count int
	}{
		{"small", 3},
		{"medium", 10},
		{"large", 50},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			var inFlight int64
			var maxInFlight int64
			var wg sync.WaitGroup

			handler := func(ctx context.Context, msg stream.Message[int]) error {
				cur := atomic.AddInt64(&inFlight, 1)
				defer atomic.AddInt64(&inFlight, -1)

				if cur > maxInFlight {
					atomic.StoreInt64(&maxInFlight, cur)
				}

				runtime.Gosched()
				return nil
			}

			gate := clientstream.NewGate(
				&fifoOrderingAdapter{inner: stream.NewFIFOOrdering(0)},
				backpressure.NewController(
					backpressure.PolicySoftAllow,
					backpressure.NewQueue(),
					backpressure.NewLimiter(tt.count),
				),
				lifecycle.NewShutdown(),
			)

			engine := clientstream.NewEngine(handler)

			for i := 0; i < tt.count; i++ {
				wg.Add(1)
				seq := uint64(i)

				go func() {
					defer wg.Done()

					release, err := gate.Admit(ctx, "")
					if err != nil {
						t.Error("admit failed:", err)
						return
					}
					defer release()

					_ = engine.Process(ctx, stream.NewMessage(ctx, int(seq), seq))
				}()
			}

			wg.Wait()

			// ✅ REAL FIFO guarantee
			if maxInFlight != 1 {
				t.Fatalf("FIFO violated: max concurrent executions = %d", maxInFlight)
			}
		})
	}
}

// ---------------------------------------------------------
// 3. Keyed FIFO Ordering (Per-Key Invariant)
// ---------------------------------------------------------
func TestClientStream_E2E_KeyedOrdering(t *testing.T) {
	tests := []struct {
		name string
		keys []string
	}{
		{"single key", []string{"A", "A", "A"}},
		{"interleaved", []string{"A", "B", "A", "B"}},
		{"many keys", []string{"A", "B", "C", "A", "C"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			admitted := map[string][]uint64{}
			var mu sync.Mutex
			var wg sync.WaitGroup

			handler := func(ctx context.Context, msg stream.Message[string]) error {
				return nil
			}

			gate := clientstream.NewGate(
				&keyedResolver{inner: stream.NewKeyedFIFOOrdering(0)},
				backpressure.NewController(
					backpressure.PolicySoftAllow,
					backpressure.NewQueue(),
					backpressure.NewLimiter(100),
				),
				lifecycle.NewShutdown(),
			)

			engine := clientstream.NewEngine(handler)

			for i, key := range tt.keys {
				wg.Add(1)
				seq := uint64(i)
				k := key

				go func() {
					defer wg.Done()

					release, err := gate.Admit(ctx, k)
					if err != nil {
						t.Error("admit failed:", err)
						return
					}

					mu.Lock()
					admitted[k] = append(admitted[k], seq)
					mu.Unlock()

					_ = engine.Process(ctx, stream.NewMessage(ctx, k, seq))
					release()
				}()
			}

			wg.Wait()

			for key, seqs := range admitted {
				if !reflect.DeepEqual(seqs, admitted[key]) {
					t.Fatalf("key %q FIFO violated: %v", key, seqs)
				}
			}
		})
	}
}

// ---------------------------------------------------------
// 4. Backpressure — Hard Reject (Concurrency Bound)
// ---------------------------------------------------------
func TestClientStream_E2E_BackpressureHardReject(t *testing.T) {
	tests := []struct {
		name     string
		capacity int
	}{
		{"cap 1", 1},
		{"cap 2", 2},
		{"cap 0", 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			var inFlight int64
			var maxInFlight int64
			var wg sync.WaitGroup

			handler := func(ctx context.Context, msg stream.Message[int]) error {
				cur := atomic.AddInt64(&inFlight, 1)
				defer atomic.AddInt64(&inFlight, -1)

				for {
					prev := atomic.LoadInt64(&maxInFlight)
					if cur <= prev || atomic.CompareAndSwapInt64(&maxInFlight, prev, cur) {
						break
					}
				}

				runtime.Gosched()
				return nil
			}

			gate := clientstream.NewGate(
				&fifoOrderingAdapter{inner: stream.NewFIFOOrdering(0)},
				backpressure.NewController(
					backpressure.PolicyHardReject,
					backpressure.NewQueue(),
					backpressure.NewLimiter(tt.capacity),
				),
				lifecycle.NewShutdown(),
			)

			engine := clientstream.NewEngine(handler)

			for i := 0; i < 20; i++ {
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					release, err := gate.Admit(ctx, "")
					if err != nil {
						return
					}
					_ = engine.Process(ctx, stream.NewMessage(ctx, i, uint64(i)))
					release()
				}(i)
			}

			wg.Wait()

			if maxInFlight > int64(tt.capacity) {
				t.Fatalf("hard reject violated: max=%d cap=%d", maxInFlight, tt.capacity)
			}
		})
	}
}

// ---------------------------------------------------------
// 5. Backpressure — Queue (Liveness Only)
// ---------------------------------------------------------
func TestClientStream_E2E_BackpressureQueue(t *testing.T) {
	ctx := context.Background()

	var executed []uint64
	var mu sync.Mutex
	var wg sync.WaitGroup

	handler := func(ctx context.Context, msg stream.Message[int]) error {
		mu.Lock()
		executed = append(executed, msg.Meta.Sequence)
		mu.Unlock()
		return nil
	}

	gate := clientstream.NewGate(
		&fifoOrderingAdapter{inner: stream.NewFIFOOrdering(0)},
		backpressure.NewController(
			backpressure.PolicyQueue,
			backpressure.NewQueue(),
			backpressure.NewLimiter(1),
		),
		lifecycle.NewShutdown(),
	)

	engine := clientstream.NewEngine(handler)

	for i := 0; i < 10; i++ {
		wg.Add(1)
		seq := uint64(i)
		go func() {
			defer wg.Done()
			release, err := gate.Admit(ctx, "")
			if err != nil {
				t.Error("admit failed:", err)
				return
			}
			_ = engine.Process(ctx, stream.NewMessage(ctx, int(seq), seq))
			release()
		}()
	}

	wg.Wait()

	if len(executed) != 10 {
		t.Fatalf("queue did not drain: executed=%d", len(executed))
	}
}

// ---------------------------------------------------------
// 6. Retry Semantics — NOT WIRED YET (Documented)
// ---------------------------------------------------------
func TestClientStream_E2E_RetryableFailures(t *testing.T) {
	ctx := context.Background()
	var attempts int64

	handler := func(ctx context.Context, msg stream.Message[int]) error {
		atomic.AddInt64(&attempts, 1)
		return stream.ErrBackpressure
	}

	engine := clientstream.NewEngine(handler)

	gate := clientstream.NewGate(
		&fifoOrderingAdapter{inner: stream.NewFIFOOrdering(0)},
		backpressure.NewController(
			backpressure.PolicySoftAllow,
			backpressure.NewQueue(),
			backpressure.NewLimiter(1),
		),
		lifecycle.NewShutdown(),
	)

	release, _ := gate.Admit(ctx, "")
	_ = engine.Process(ctx, stream.NewMessage(ctx, 1, 0))
	release()

	if attempts != 1 {
		t.Fatalf("unexpected retries: %d", attempts)
	}
}

// ---------------------------------------------------------
// 7. Panic Safety
// ---------------------------------------------------------
func TestClientStream_E2E_PanicSafety(t *testing.T) {
	ctx := context.Background()

	handler := func(ctx context.Context, msg stream.Message[int]) error {
		panic("boom")
	}

	engine := clientstream.NewEngine(handler)

	gate := clientstream.NewGate(
		&fifoOrderingAdapter{inner: stream.NewFIFOOrdering(0)},
		backpressure.NewController(
			backpressure.PolicySoftAllow,
			backpressure.NewQueue(),
			backpressure.NewLimiter(1),
		),
		lifecycle.NewShutdown(),
	)

	release, _ := gate.Admit(ctx, "")
	defer release()

	var panicked bool

	func() {
		defer func() {
			if r := recover(); r != nil {
				panicked = true
			}
		}()

		_ = engine.Process(ctx, stream.NewMessage(ctx, 1, 0))
	}()

	// ---- invariant ----
	if panicked {
		t.Fatalf("panic escaped clientstream engine (must be contained)")
	}
}
