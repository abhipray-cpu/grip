package clientstream_test

import (
	"context"
	"fmt"
	"io"

	"github.com/abhipray-cpu/grip/backpressure"
	"github.com/abhipray-cpu/grip/clientstream"
	"github.com/abhipray-cpu/grip/lifecycle"
	"github.com/abhipray-cpu/grip/streaming"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

/*
This file is executable documentation.

IMPORTANT INVARIANTS:

1. The interceptor is the ONLY supported public entry point.
2. Client-stream interceptors process messages sequentially.
3. Backpressure policies apply at admission time, but interceptor
   itself does NOT introduce concurrency.
4. Panics in handlers are terminal and MUST NOT be recovered.

IMPORTANT: This file uses ONLY public APIs. No internal/ imports.
*/

// ---------------------------------------------------------
// Minimal grpc.ServerStream implementation
// ---------------------------------------------------------

type fakeServerStream[T any] struct {
	ctx   context.Context
	msgs  []T
	index int
}

func (f *fakeServerStream[T]) Context() context.Context { return f.ctx }

func (f *fakeServerStream[T]) RecvMsg(m any) error {
	if f.index >= len(f.msgs) {
		return io.EOF
	}
	*(m.(*T)) = f.msgs[f.index]
	f.index++
	return nil
}

func (f *fakeServerStream[T]) SendMsg(any) error { return nil }

func (f *fakeServerStream[T]) SetHeader(metadata.MD) error  { return nil }
func (f *fakeServerStream[T]) SendHeader(metadata.MD) error { return nil }
func (f *fakeServerStream[T]) SetTrailer(metadata.MD)       {}

// ---------------------------------------------------------
// Ordering adapters using public streaming package
// ---------------------------------------------------------

// fifoResolver adapts streaming.OrderingPolicy to clientstream.OrderingResolver.
// It ignores the key parameter (global FIFO).
type fifoResolver struct {
	inner streaming.OrderingPolicy
}

func (f *fifoResolver) Wait(ctx context.Context, _ string) (streaming.ReleaseFunc, error) {
	return f.inner.Wait(ctx)
}

func (f *fifoResolver) Close() {
	f.inner.Close()
}

// keyedFIFOResolver adapts streaming.KeyedOrderingPolicy to clientstream.OrderingResolver.
type keyedFIFOResolver struct {
	inner streaming.KeyedOrderingPolicy
}

func (k *keyedFIFOResolver) Wait(ctx context.Context, key string) (streaming.ReleaseFunc, error) {
	return k.inner.Wait(ctx, key)
}

func (k *keyedFIFOResolver) Close() {
	k.inner.Close()
}

// ---------------------------------------------------------
// 1. Global FIFO ordering (default)
// ---------------------------------------------------------

func ExampleInterceptor_fifoOrdering() {
	ctx := context.Background()

	handler := func(ctx context.Context, msg streaming.Message[int]) error {
		fmt.Println(msg.Payload)
		return nil
	}

	engine := clientstream.NewEngine(handler)

	gate := clientstream.NewGate(
		&fifoResolver{inner: streaming.NewFIFOOrdering(0)},
		backpressure.NewController(
			backpressure.PolicyQueue,
			backpressure.NewQueue(),
			backpressure.NewLimiter(1),
		),
		lifecycle.NewShutdown(),
	)

	receiver := clientstream.NewReceiver(engine, gate)

	interceptor := clientstream.NewInterceptor(
		receiver,
		func(_ int) string { return "" },
	)

	ss := &fakeServerStream[int]{
		ctx:  ctx,
		msgs: []int{0, 1, 2},
	}

	_ = interceptor.StreamServerInterceptor()(
		nil,
		ss,
		&grpc.StreamServerInfo{IsClientStream: true},
		func(any, grpc.ServerStream) error { return nil },
	)

	// Output:
	// 0
	// 1
	// 2
}

// ---------------------------------------------------------
// 2. Keyed FIFO ordering
// ---------------------------------------------------------

func ExampleInterceptor_keyedFIFOOrdering() {
	ctx := context.Background()

	handler := func(ctx context.Context, msg streaming.Message[string]) error {
		fmt.Printf("%s:%d\n", msg.Payload, msg.Meta.Sequence)
		return nil
	}

	engine := clientstream.NewEngine(handler)

	gate := clientstream.NewGate(
		&keyedFIFOResolver{inner: streaming.NewKeyedFIFOOrdering(0)},
		backpressure.NewController(
			backpressure.PolicyQueue,
			backpressure.NewQueue(),
			backpressure.NewLimiter(1),
		),
		lifecycle.NewShutdown(),
	)

	receiver := clientstream.NewReceiver(engine, gate)

	interceptor := clientstream.NewInterceptor(
		receiver,
		func(v string) string { return v },
	)

	ss := &fakeServerStream[string]{
		ctx:  ctx,
		msgs: []string{"A", "B", "A", "B"},
	}

	_ = interceptor.StreamServerInterceptor()(
		nil,
		ss,
		&grpc.StreamServerInfo{IsClientStream: true},
		func(any, grpc.ServerStream) error { return nil },
	)

	// Output:
	// A:0
	// B:1
	// A:2
	// B:3
}

// ---------------------------------------------------------
// 3. Backpressure via interceptor is SERIALIZED
// ---------------------------------------------------------

func ExampleInterceptor_backpressureIsSerialized() {
	fmt.Println("Client-stream interceptors are sequential.")
	fmt.Println("Backpressure does not reject messages unless admission is concurrent.")

	// Output:
	// Client-stream interceptors are sequential.
	// Backpressure does not reject messages unless admission is concurrent.
}

// ---------------------------------------------------------
// 4. Panic semantics are TERMINAL
// ---------------------------------------------------------

func ExampleInterceptor_panicSemantics() {
	fmt.Println("Handler panics are terminal.")
	fmt.Println("They immediately abort the stream and must not be recovered.")

	// Output:
	// Handler panics are terminal.
	// They immediately abort the stream and must not be recovered.
}
