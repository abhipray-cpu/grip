package test

import (
	"context"
	"fmt"
	"time"

	"github.com/abhipray-cpu/grip/bidistream"
	"github.com/abhipray-cpu/grip/streaming"
)

/*
===========================================================
 Example — Bidirectional Stream (Lifecycle & Invariants)
===========================================================

This example demonstrates the *intended* usage of bidistream.

Key ideas shown here:
- Single shared session
- Inbound (Receiver) and outbound (Sender)
- Ordering and backpressure wiring
- Half-close vs full-close semantics
- Shutdown safety

This file is documentation-first:
- Comments describe invariants
- Code demonstrates correct usage
- No edge cases, no fuzzing, no stress

IMPORTANT: This file uses ONLY public APIs. No internal/ imports.
*/

func Example_bidirectionalStream() {
	ctx := context.Background()

	// -----------------------------------------------------
	// 1) Create and open a session
	// -----------------------------------------------------
	//
	// A Session represents one bidirectional stream.
	// Both inbound and outbound sides share it.
	//
	// Invariants:
	// - Open() is idempotent
	// - Only the first Open() succeeds
	//

	session := bidistream.NewSession(ctx, bidistream.DefaultOptions())
	session.Open()

	// -----------------------------------------------------
	// 2) Ordering & backpressure
	// -----------------------------------------------------
	//
	// Ordering controls execution order.
	// Backpressure controls capacity.
	//

	ordering := &orderingAdapter{
		p: streaming.NewFIFOOrdering(0),
	}

	backpressure := &noopBackpressure{}

	// -----------------------------------------------------
	// 3) Inbound engine (client → server)
	// -----------------------------------------------------
	//
	// The engine:
	// - Executes user code
	// - Contains panics
	// - Applies retries if configured
	//
	// NOTE:
	// streaming.Message wraps the payload with metadata.
	// Ordering is demonstrated via sequence numbers.
	//

	inboundEngine := bidistream.NewEngine(
		bidistream.NoopOrdering(),
		func(ctx context.Context, msg streaming.Message[int]) error {
			fmt.Println("inbound seq:", msg.Meta.Sequence)
			return nil
		},
	)

	receiver := bidistream.NewReceiver(
		session,
		inboundEngine,
		ordering,
		backpressure,
	)

	// -----------------------------------------------------
	// 4) Outbound engine (server → client)
	// -----------------------------------------------------

	outboundEngine := bidistream.NewEngine(
		bidistream.NoopOrdering(),
		func(ctx context.Context, msg streaming.Message[int]) error {
			fmt.Println("outbound seq:", msg.Meta.Sequence)
			return nil
		},
	)

	sender := bidistream.NewSender(
		session,
		outboundEngine,
		ordering,
		backpressure,
	)

	// -----------------------------------------------------
	// 5) Normal bidirectional usage
	// -----------------------------------------------------

	_ = receiver.Receive(ctx, 1, "key", 1)
	_ = sender.Send(ctx, 1, "key", 1)

	// -----------------------------------------------------
	// 6) Half-close semantics
	// -----------------------------------------------------
	//
	// Closing the receiver means:
	// - Client will not send more messages
	// - Outbound traffic is still allowed
	//

	_ = receiver.Close()

	// Still valid: server → client
	_ = sender.Send(ctx, 2, "key", 2)

	// -----------------------------------------------------
	// 7) Full close (server side)
	// -----------------------------------------------------
	//
	// Closing the sender:
	// - Terminates the session
	// - Further Send() calls fail
	//

	_ = sender.Close()

	err := sender.Send(ctx, 3, "key", 3)
	fmt.Println("send after close:", err != nil)

	// -----------------------------------------------------
	// 8) Shutdown guarantees
	// -----------------------------------------------------
	//
	// Invariants:
	// - Shutdown is idempotent
	// - First reason wins
	// - APIs never panic after shutdown
	//

	session.Shutdown(context.Canceled, true)

	// Safe no-ops after shutdown
	_ = receiver.Close()
	_ = sender.Close()

	// -----------------------------------------------------
	// 9) Termination guarantee
	// -----------------------------------------------------
	//
	// Every bidistream must eventually terminate.
	// Contexts provide the final safety net.
	//

	ctx2, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()

	_ = ctx2

	// Output:
	// inbound seq: 1
	// outbound seq: 1
	// outbound seq: 2
	// send after close: true
}
