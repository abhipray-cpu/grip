package bidistream

import (
	"context"
	"io"
	"sync/atomic"

	"google.golang.org/grpc"

	istream "github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 Ordering Key Resolver
===========================================================

Interceptor is responsible for resolving ordering keys
before delegating to Receiver / Sender.

Receiver and Sender enforce ordering;
Interceptor DECIDES the key.
*/

type OrderingKeyResolver[T any] func(ctx context.Context, msg T) string

func defaultOrderingKey[T any](context.Context, T) string {
	return ""
}

/*
===========================================================
 Interceptor — Public Entry Point
===========================================================

Interceptor wires transport ↔ bidistream core.

It owns:
- Stream open
- Bidirectional loops
- Ordering key resolution
- Transport interaction

It does NOT:
- Apply ordering
- Apply backpressure
- Execute user handlers
- Implement retries
*/

type Interceptor[In any, Out any] struct {
	session  *Session
	receiver *Receiver[In]
	sender   *Sender[Out]

	inKey  OrderingKeyResolver[In]
	outKey OrderingKeyResolver[Out]
}

/*
-----------------------------------------------------------
 Construction
-----------------------------------------------------------
*/

func NewInterceptor[In any, Out any](
	session *Session,
	receiver *Receiver[In],
	sender *Sender[Out],
	inKey OrderingKeyResolver[In],
	outKey OrderingKeyResolver[Out],
) *Interceptor[In, Out] {

	if inKey == nil {
		inKey = defaultOrderingKey[In]
	}
	if outKey == nil {
		outKey = defaultOrderingKey[Out]
	}

	return &Interceptor[In, Out]{
		session:  session,
		receiver: receiver,
		sender:   sender,
		inKey:    inKey,
		outKey:   outKey,
	}
}

/*
-----------------------------------------------------------
 Entry Point
-----------------------------------------------------------
*/

// Handle attaches bidistream logic to a gRPC server stream.
//
// This method blocks until the stream terminates.
func (i *Interceptor[In, Out]) Handle(
	ctx context.Context,
	stream grpc.ServerStream,
	sendQueue <-chan Out, // produced by user handler
) error {

	// Open session exactly once
	if !i.session.Open() {
		return ErrSessionClosed
	}

	var seq atomic.Uint64
	inErr := make(chan error, 1)
	outErr := make(chan error, 1)

	/*
		=====================================================
		 Inbound Loop — Client → Server
		=====================================================
	*/
	go func() {
		defer close(inErr)

		for {
			var msg In
			err := stream.RecvMsg(&msg)

			if err == io.EOF {
				inErr <- i.receiver.Close()
				return
			}
			if err != nil {
				inErr <- err
				return
			}

			key := i.inKey(ctx, msg)

			if err := i.receiver.Receive(
				ctx,
				msg,
				key,
				seq.Add(1)-1,
			); err != nil {
				inErr <- err
				return
			}
		}
	}()

	/*
		=====================================================
		 Outbound Loop — Server → Client
		=====================================================
	*/
	go func() {
		defer close(outErr)

		for {
			select {
			case msg, ok := <-sendQueue:
				if !ok {
					outErr <- i.sender.Close()
					return
				}

				key := i.outKey(ctx, msg)

				if err := i.sender.Send(
					ctx,
					msg,
					key,
					seq.Add(1)-1,
				); err != nil {
					outErr <- err
					return
				}

				if err := stream.SendMsg(msg); err != nil {
					outErr <- err
					return
				}

			case <-i.session.Context().Done():
				outErr <- i.sender.Close()
				return
			}
		}
	}()

	/*
		=====================================================
		 Termination Coordination
		=====================================================
	*/
	select {
	case err := <-inErr:
		i.session.Shutdown(err, false)
		return istream.ErrorToGRPCStatus(ctx, err).Err()

	case err := <-outErr:
		i.session.Shutdown(err, true)
		return istream.ErrorToGRPCStatus(ctx, err).Err()

	case <-ctx.Done():
		i.session.Shutdown(ctx.Err(), true)
		return istream.ErrorToGRPCStatus(ctx, ctx.Err()).Err()
	}
}
