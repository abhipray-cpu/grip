package clientstream

import (
	"io"

	"google.golang.org/grpc"

	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================

	gRPC Interceptor — Client Stream Adapter

===========================================================

Responsibilities:
- Bridge gRPC client-stream transport → Receiver
- Drive Recv loop
- Extract ordering key
- Respect context cancellation
- Handle EOF correctly
- Surface final error as gRPC status

Interceptor does NOT:
- Enforce ordering
- Enforce backpressure
- Execute handlers
- Retry messages
*/

type OrderingKeyFunc[T any] func(T) string

type Interceptor[T any] struct {
	receiver      *Receiver[T]
	orderingKeyFn OrderingKeyFunc[T]
}

// NewInterceptor constructs a client-stream interceptor.
//
// orderingKeyFn extracts ordering key from incoming message.
// Use a constant key ("") for global FIFO ordering.
func NewInterceptor[T any](
	receiver *Receiver[T],
	orderingKeyFn OrderingKeyFunc[T],
) *Interceptor[T] {

	if receiver == nil {
		panic("clientstream: nil receiver")
	}

	if orderingKeyFn == nil {
		panic("clientstream: nil ordering key function")
	}

	return &Interceptor[T]{
		receiver:      receiver,
		orderingKeyFn: orderingKeyFn,
	}
}

// StreamServerInterceptor returns a gRPC StreamServerInterceptor
// for client-side streaming RPCs.
func (i *Interceptor[T]) StreamServerInterceptor() grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {

		ctx := ss.Context()

		// Only client-streaming RPCs
		if !info.IsClientStream {
			return handler(srv, ss)
		}

		for {
			var msg T

			// Receive next message from client
			err := ss.RecvMsg(&msg)
			if err == io.EOF {
				// Client finished sending
				break
			}

			if err != nil {
				// Transport-level failure
				return stream.ErrorToGRPCStatus(ss.Context(), err).Err()
			}

			// Extract ordering key
			key := i.orderingKeyFn(msg)

			// Delegate intake to Receiver
			if err := i.receiver.Receive(ctx, msg, key); err != nil {
				// Receiver decides terminality
				return stream.ErrorToGRPCStatus(ctx, err).Err()
			}
		}

		// All messages processed successfully
		return nil
	}
}
