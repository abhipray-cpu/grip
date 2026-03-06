package test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/bidistream"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 Test-only helpers
===========================================================
*/

// noopBackpressure implements bidistream.BackpressureController
type noopBackpressure struct{}

func (n *noopBackpressure) Acquire(ctx context.Context) (any, error) {
	return struct{}{}, nil
}
func (n *noopBackpressure) Release(token any) {}

// orderingAdapter adapts stream.OrderingPolicy → bidistream.OrderingResolver
type orderingAdapter struct {
	p stream.OrderingPolicy
}

func (o *orderingAdapter) Wait(ctx context.Context, key string) (stream.ReleaseFunc, error) {
	return o.p.Wait(ctx)
}

func (o *orderingAdapter) Close() {
	o.p.Close()
}

/*
===========================================================
 E2E TESTS — Bidirectional Stream (Classification Based)
===========================================================
*/

//
// ---------------------------------------------------------
// 1) Lifecycle & Wiring
// ---------------------------------------------------------
//

func TestE2E_Lifecycle(t *testing.T) {
	tests := []struct {
		name              string
		openCalls         int
		expectSingleOpen  bool
		expectSharedState bool
	}{
		{
			name:              "single_session_single_open",
			openCalls:         1,
			expectSingleOpen:  true,
			expectSharedState: true,
		},
		{
			name:              "open_called_multiple_times",
			openCalls:         2,
			expectSingleOpen:  true,
			expectSharedState: true,
		},
		{
			name:              "session_shared_across_flows",
			openCalls:         1,
			expectSingleOpen:  true,
			expectSharedState: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// --- session ---
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())

			openSuccess := 0
			for i := 0; i < tt.openCalls; i++ {
				if s.Open() {
					openSuccess++
				}
			}

			if tt.expectSingleOpen && openSuccess != 1 {
				t.Fatalf("expected exactly one successful Open(), got %d", openSuccess)
			}

			// --- engines ---
			inboundEngine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					return nil
				},
			)

			outboundEngine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					return nil
				},
			)

			// --- adapters ---
			ordering := &orderingAdapter{p: stream.NewFIFOOrdering(0)}
			backpressure := &noopBackpressure{}

			receiver := bidistream.NewReceiver(
				s,
				inboundEngine,
				ordering,
				backpressure,
			)

			sender := bidistream.NewSender(
				s,
				outboundEngine,
				ordering,
				backpressure,
			)

			if tt.expectSharedState {
				if receiver == nil || sender == nil {
					t.Fatalf("receiver or sender is nil")
				}

				// client half-close (inbound)
				if err := receiver.Close(); err != nil {
					t.Fatalf("receiver close failed: %v", err)
				}

				// outbound MUST still succeed after client half-close
				if err := sender.Send(ctx, 1, "k", 1); err != nil {
					t.Fatalf("outbound send should succeed after inbound close, got: %v", err)
				}

				// now server closes outbound
				if err := sender.Close(); err != nil {
					t.Fatalf("sender close failed: %v", err)
				}

				// further outbound sends must fail
				if err := sender.Send(ctx, 2, "k", 2); err == nil {
					t.Fatalf("expected outbound send to fail after server close")
				}
			}
		})
	}
}

//
// ---------------------------------------------------------
// 2) Inbound Flow
// ---------------------------------------------------------
//

func TestE2E_InboundFlow(t *testing.T) {
	tests := []struct {
		name           string
		messageCount   int
		expectHandled  int
		expectRejected bool
		expectShutdown bool
	}{
		{
			name:          "single_message",
			messageCount:  1,
			expectHandled: 1,
		},
		{
			name:           "ordering_violation",
			messageCount:   2,
			expectRejected: true,
		},
		{
			name:           "panic_is_non_terminal",
			messageCount:   1,
			expectShutdown: false, // IMPORTANT: inbound panic does NOT shutdown session
		},
		{
			name:          "handler_error_non_terminal",
			messageCount:  1,
			expectHandled: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			handled := 0

			// ---- session ----
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- ordering ----
			var orderCount int
			ordering := &fakeOrdering{
				waitFn: func(ctx context.Context, key string) (stream.ReleaseFunc, error) {
					orderCount++
					if tt.name == "ordering_violation" && orderCount > 1 {
						return nil, bidistream.ErrOrderingBroken
					}
					return func() {}, nil
				},
			}

			backpressure := &noopBackpressure{}

			// ---- engine ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					if tt.name == "panic_is_non_terminal" {
						panic("boom")
					}
					if tt.name == "handler_error_non_terminal" {
						return context.Canceled
					}
					handled++
					return nil
				},
			)

			receiver := bidistream.NewReceiver(
				s,
				engine,
				ordering,
				backpressure,
			)

			var rejected bool
			var panicked bool

			func() {
				defer func() {
					if r := recover(); r != nil {
						panicked = true
					}
				}()

				for i := 0; i < tt.messageCount; i++ {
					if err := receiver.Receive(ctx, i, "k", uint64(i)); err != nil {
						rejected = true
						return
					}
				}
			}()

			// ---- invariants ----

			// Panics inside handlers MUST be contained
			if panicked {
				t.Fatalf("panic escaped Receiver.Receive (must be contained)")
			}

			if tt.expectHandled > 0 && handled != tt.expectHandled {
				t.Fatalf("expected %d handled messages, got %d", tt.expectHandled, handled)
			}

			if tt.expectRejected && !rejected {
				t.Fatalf("expected message rejection")
			}

			if tt.expectShutdown && s.State() != bidistream.StateClosed {
				t.Fatalf("expected session shutdown, got state %v", s.State())
			}

			if !tt.expectShutdown && s.State() == bidistream.StateClosed {
				t.Fatalf("unexpected session shutdown")
			}
		})
	}
}

//
// ---------------------------------------------------------
// 3) Outbound Flow
// ---------------------------------------------------------
//

func TestE2E_OutboundFlow(t *testing.T) {
	tests := []struct {
		name           string
		sendCount      int
		expectSent     int
		expectShutdown bool
	}{
		{
			name:       "single_send",
			sendCount:  1,
			expectSent: 1,
		},
		{
			name:           "handler_error_terminal",
			sendCount:      1,
			expectShutdown: true,
		},
		{
			name:           "panic_is_terminal",
			sendCount:      1,
			expectShutdown: true, // ✅ outbound panic is fatal
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			sent := 0

			// ---- session ----
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- ordering ----
			ordering := &fakeOrdering{
				waitFn: func(ctx context.Context, key string) (stream.ReleaseFunc, error) {
					return func() {}, nil
				},
			}

			backpressure := &noopBackpressure{}

			// ---- engine ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					switch tt.name {
					case "handler_error_terminal":
						return context.Canceled
					case "panic_is_terminal":
						panic("boom")
					default:
						sent++
						return nil
					}
				},
			)

			sender := bidistream.NewSender(
				s,
				engine,
				ordering,
				backpressure,
			)

			var panicked bool

			func() {
				defer func() {
					if r := recover(); r != nil {
						panicked = true
					}
				}()

				for i := 0; i < tt.sendCount; i++ {
					_ = sender.Send(ctx, i, "k", uint64(i))
				}
			}()

			// ---- invariants ----

			// Panic must NEVER escape Send
			if panicked {
				t.Fatalf("panic escaped Sender.Send (must be contained)")
			}

			if tt.expectSent > 0 && sent != tt.expectSent {
				t.Fatalf("expected %d sent messages, got %d", tt.expectSent, sent)
			}

			if tt.expectShutdown && s.State() != bidistream.StateClosed {
				t.Fatalf(
					"expected terminal session shutdown, got state %v",
					s.State(),
				)
			}

			if !tt.expectShutdown && s.State() == bidistream.StateClosed {
				t.Fatalf("unexpected session shutdown")
			}
		})
	}
}

//
// ---------------------------------------------------------
// 4) Bidirectional Concurrency
// ---------------------------------------------------------
//

func TestE2E_BidirectionalConcurrency(t *testing.T) {
	tests := []struct {
		name             string
		inboundMessages  int
		outboundMessages int
		expectDeadlock   bool
		expectCrossBlock bool
	}{
		{
			name:             "concurrent_send_and_recv",
			inboundMessages:  10,
			outboundMessages: 10,
			expectDeadlock:   false,
			expectCrossBlock: false,
		},
		{
			name:             "inbound_blocked_outbound_flows",
			inboundMessages:  1,
			outboundMessages: 5,
			expectDeadlock:   false,
			expectCrossBlock: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()

			// ---- counters ----
			var inboundHandled int32
			var outboundHandled int32

			// ---- session ----
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- shared ordering / backpressure ----
			ordering := &orderingAdapter{p: stream.NewFIFOOrdering(0)}
			backpressure := &noopBackpressure{}

			// ---- inbound engine ----
			inboundEngine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					atomic.AddInt32(&inboundHandled, 1)
					return nil
				},
			)

			// ---- outbound engine ----
			outboundEngine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					atomic.AddInt32(&outboundHandled, 1)
					return nil
				},
			)

			receiver := bidistream.NewReceiver(
				s,
				inboundEngine,
				ordering,
				backpressure,
			)

			sender := bidistream.NewSender(
				s,
				outboundEngine,
				ordering,
				backpressure,
			)

			var wg sync.WaitGroup
			wg.Add(2)

			// ---- inbound goroutine ----
			go func() {
				defer wg.Done()
				for i := 0; i < tt.inboundMessages; i++ {
					if err := receiver.Receive(ctx, i, "in", uint64(i)); err != nil {
						return
					}
				}
			}()

			// ---- outbound goroutine ----
			go func() {
				defer wg.Done()
				for i := 0; i < tt.outboundMessages; i++ {
					if err := sender.Send(ctx, i, "out", uint64(i)); err != nil {
						return
					}
				}
			}()

			done := make(chan struct{})
			go func() {
				wg.Wait()
				close(done)
			}()

			select {
			case <-done:
				// success path
			case <-ctx.Done():
				if !tt.expectDeadlock {
					t.Fatalf("test timed out: possible deadlock or cross-blocking")
				}
			}

			// ---- assertions ----

			if inboundHandled == 0 && tt.inboundMessages > 0 {
				t.Fatalf("inbound messages were blocked")
			}

			if outboundHandled == 0 && tt.outboundMessages > 0 {
				t.Fatalf("outbound messages were blocked")
			}

			if tt.expectCrossBlock {
				if inboundHandled == 0 || outboundHandled == 0 {
					// expected
					return
				}
				t.Fatalf("expected cross-blocking but both flows progressed")
			}

			if s.State() == bidistream.StateClosed {
				t.Fatalf("unexpected session termination during concurrency")
			}
		})
	}
}

//
// ---------------------------------------------------------
// 5) Ordering Guarantees
// ---------------------------------------------------------
//

func TestE2E_Ordering(t *testing.T) {
	tests := []struct {
		name          string
		mode          string
		inputOrder    []uint64
		expectedOrder []uint64
	}{
		{
			name:          "fifo_ordering",
			mode:          "fifo",
			inputOrder:    []uint64{1, 2, 3},
			expectedOrder: []uint64{1, 2, 3},
		},
		{
			name:          "keyed_fifo_ordering",
			mode:          "keyed",
			inputOrder:    []uint64{1, 1, 2, 2},
			expectedOrder: []uint64{1, 1, 2, 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			var mu sync.Mutex
			executed := []uint64{}

			// ---- session ----
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- engine (FIFO only) ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					mu.Lock()
					executed = append(executed, msg.Meta.Sequence)
					mu.Unlock()
					return nil
				},
			)

			// ---- ordering resolver ----
			var resolver bidistream.OrderingResolver
			switch tt.mode {
			case "fifo":
				resolver = &orderingAdapter{
					p: stream.NewFIFOOrdering(0),
				}
			case "keyed":
				resolver = stream.NewKeyedFIFOOrdering(0)
			default:
				t.Fatalf("unknown ordering mode: %s", tt.mode)
			}

			receiver := bidistream.NewReceiver(
				s,
				engine,
				resolver,
				&noopBackpressure{},
			)

			// ---- send messages ----
			for i, seq := range tt.inputOrder {
				key := "k"
				if tt.mode == "keyed" {
					key = fmt.Sprintf("key-%d", seq)
				}

				if err := receiver.Receive(ctx, i, key, seq); err != nil {
					t.Fatalf("receive failed: %v", err)
				}
			}

			// ---- assertions ----
			if len(executed) != len(tt.expectedOrder) {
				t.Fatalf(
					"expected %d executions, got %d (%v)",
					len(tt.expectedOrder),
					len(executed),
					executed,
				)
			}

			for i := range tt.expectedOrder {
				if executed[i] != tt.expectedOrder[i] {
					t.Fatalf(
						"ordering mismatch at %d: expected seq %d, got %d",
						i,
						tt.expectedOrder[i],
						executed[i],
					)
				}
			}
		})
	}
}

//
// ---------------------------------------------------------
// 6) Backpressure Semantics
// ---------------------------------------------------------
//

func TestE2E_Backpressure(t *testing.T) {
	tests := []struct {
		name           string
		capacity       int
		messageCount   int
		expectRejected bool
	}{
		{name: "hard_reject", capacity: 1, messageCount: 2, expectRejected: true},
		{name: "queue_allows_wait", capacity: 1, messageCount: 2, expectRejected: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// ---- session ----
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- ordering (no-op FIFO) ----
			ordering := &orderingAdapter{
				p: stream.NewFIFOOrdering(0),
			}

			// ---- controlled backpressure ----
			acquired := 0
			releaseCh := make(chan struct{})

			backpressure := &fakeBackpressure{
				acquireFn: func(ctx context.Context) (any, error) {
					if acquired >= tt.capacity {
						if tt.expectRejected {
							return nil, bidistream.ErrInboundAdmissionRejected
						}

						// block until released
						select {
						case <-releaseCh:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}
					acquired++
					return struct{}{}, nil
				},
			}

			// ---- engine ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					// simulate work
					time.Sleep(10 * time.Millisecond)
					return nil
				},
			)

			receiver := bidistream.NewReceiver(
				s,
				engine,
				ordering,
				backpressure,
			)

			errCh := make(chan error, tt.messageCount)

			// ---- send messages concurrently ----
			for i := 0; i < tt.messageCount; i++ {
				go func(seq int) {
					err := receiver.Receive(ctx, seq, "k", uint64(seq))
					errCh <- err
				}(i)
			}

			// ---- allow unblock if queueing ----
			if !tt.expectRejected {
				time.Sleep(20 * time.Millisecond)
				close(releaseCh)
			}

			// ---- collect results ----
			var rejected int
			for i := 0; i < tt.messageCount; i++ {
				if err := <-errCh; err != nil {
					rejected++
				}
			}

			if tt.expectRejected && rejected == 0 {
				t.Fatalf("expected backpressure rejection, got none")
			}

			if !tt.expectRejected && rejected > 0 {
				t.Fatalf("unexpected rejection under queueing backpressure")
			}
		})
	}
}

//
// ---------------------------------------------------------
// 7) Retry Semantics
// ---------------------------------------------------------
//

func TestE2E_Retry(t *testing.T) {
	tests := []struct {
		name        string
		failures    int
		expectCalls int
	}{
		{
			name:        "inbound_does_not_retry",
			failures:    2,
			expectCalls: 1, // IMPORTANT
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			callCount := 0
			retryErr := errors.New("retryable error")

			// ---- session ----
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- engine ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					callCount++
					return retryErr
				},
			)

			receiver := bidistream.NewReceiver(
				s,
				engine,
				&orderingAdapter{p: stream.NewFIFOOrdering(0)},
				&noopBackpressure{},
			)

			// ---- execute ----
			err := receiver.Receive(ctx, 1, "k", 1)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}

			// ---- assertions ----
			if callCount != tt.expectCalls {
				t.Fatalf(
					"expected %d handler call(s), got %d",
					tt.expectCalls,
					callCount,
				)
			}
		})
	}
}

//
// ---------------------------------------------------------
// 8) Half-Close Semantics
// ---------------------------------------------------------
//

func TestE2E_HalfClose(t *testing.T) {
	tests := []struct {
		name              string
		clientCloses      bool
		serverCloses      bool
		expectInboundErr  bool
		expectOutboundErr bool
	}{
		{
			name:             "client_half_close",
			clientCloses:     true,
			expectInboundErr: true,
		},
		{
			name:              "server_half_close",
			serverCloses:      true,
			expectOutboundErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			// ---- session ----
			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- engine ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					return nil
				},
			)

			ordering := &orderingAdapter{p: stream.NewFIFOOrdering(0)}
			backpressure := &noopBackpressure{}

			receiver := bidistream.NewReceiver(
				s,
				engine,
				ordering,
				backpressure,
			)

			sender := bidistream.NewSender(
				s,
				engine,
				ordering,
				backpressure,
			)

			// ---- apply half-close ----
			if tt.clientCloses {
				if err := receiver.Close(); err != nil {
					t.Fatalf("client close failed: %v", err)
				}
			}

			if tt.serverCloses {
				if err := sender.Close(); err != nil {
					t.Fatalf("server close failed: %v", err)
				}
			}

			// ---- inbound check ----
			inErr := receiver.Receive(ctx, 1, "k", 1)
			if tt.expectInboundErr {
				if inErr == nil {
					t.Fatalf("expected inbound error, got nil")
				}
			} else {
				if inErr != nil {
					t.Fatalf("unexpected inbound error: %v", inErr)
				}
			}

			// ---- outbound check ----
			outErr := sender.Send(ctx, 1, "k", 1)
			if tt.expectOutboundErr {
				if outErr == nil {
					t.Fatalf("expected outbound error, got nil")
				}
			} else {
				if outErr != nil {
					t.Fatalf("unexpected outbound error: %v", outErr)
				}
			}
		})
	}
}

//
// ---------------------------------------------------------
// 9) Shutdown Semantics
// ---------------------------------------------------------
//

func TestE2E_Shutdown(t *testing.T) {
	tests := []struct {
		name            string
		shutdownSource  string
		expectTerminal  bool
		firstReasonWins bool
	}{
		{
			name:           "panic_shutdown",
			shutdownSource: "panic",
			expectTerminal: true,
		},
		{
			name:            "multiple_shutdown_calls",
			shutdownSource:  "error_then_panic",
			firstReasonWins: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			var firstErr error

			// ---- first shutdown ----
			switch tt.shutdownSource {
			case "panic":
				firstErr = errors.New("panic recovered")
				s.Shutdown(firstErr, true)

			case "error_then_panic":
				firstErr = errors.New("first error")
				s.Shutdown(firstErr, true)
			}

			// ---- optional second shutdown ----
			if tt.shutdownSource == "error_then_panic" {
				s.Shutdown(errors.New("second panic"), true)
			}

			// ---- assertions ----

			if tt.expectTerminal {
				if s.State() != bidistream.StateClosed {
					t.Fatalf(
						"expected terminal shutdown, got state %v",
						s.State(),
					)
				}
			}

			if tt.firstReasonWins {
				reason := s.ShutdownReason()
				if reason == nil {
					t.Fatalf("expected shutdown reason to be set")
				}
				if reason != firstErr {
					t.Fatalf(
						"shutdown reason mutated: expected %v, got %v",
						firstErr,
						reason,
					)
				}
			}
		})
	}
}

//
// ---------------------------------------------------------
// 10) Context & Cancellation
// ---------------------------------------------------------
//

func TestE2E_ContextCancellation(t *testing.T) {
	tests := []struct {
		name           string
		cancelContext  bool
		expectShutdown bool
	}{
		{
			name:           "context_cancel_propagates",
			cancelContext:  true,
			expectShutdown: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parentCtx, cancel := context.WithCancel(context.Background())
			defer cancel()

			s := bidistream.NewSession(parentCtx, bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// cancel parent context
			if tt.cancelContext {
				cancel()
			}

			// session context MUST be cancelled
			select {
			case <-s.Context().Done():
				// expected
			default:
				t.Fatalf("expected session context to be cancelled")
			}

			// inbound admission must be rejected
			if err := s.AllowInbound(); err == nil {
				t.Fatalf("expected inbound admission to be rejected after context cancellation")
			}

			// outbound admission must be rejected
			if err := s.AllowOutbound(); err == nil {
				t.Fatalf("expected outbound admission to be rejected after context cancellation")
			}

			// IMPORTANT:
			// State is NOT required to transition on context cancellation.
			// Lifecycle mutation happens ONLY via Shutdown().
		})
	}
}
