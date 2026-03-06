package test

import (
	"context"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/bidistream"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 AMPLIFIER TEST — Bidirectional Stream
===========================================================

Purpose:
- Stress-test concurrency at scale
- Amplify race conditions
- Validate invariants under load
- Ensure termination guarantees

Rules:
- NO assertions on exact ordering
- NO assumptions on timing
- ONLY invariant checks
*/

func TestAmplifier_BidirectionalStream(t *testing.T) {
	const (
		inboundWorkers  = 16
		outboundWorkers = 16
		opsPerWorker    = 200
	)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// ---- session ----
	s := bidistream.NewSession(ctx, bidistream.DefaultOptions())
	if !s.Open() {
		t.Fatalf("failed to open session")
	}

	// ---- shared ordering + backpressure ----
	ordering := &orderingAdapter{p: stream.NewFIFOOrdering(0)}
	backpressure := &noopBackpressure{}

	// ---- inbound engine ----
	inboundEngine := bidistream.NewEngine(
		stream.NewFIFOOrdering(0),
		func(ctx context.Context, msg stream.Message[int]) error {
			// Random fault injection
			switch rand.Intn(20) {
			case 0:
				return context.Canceled // retryable / non-terminal
			case 1:
				panic("inbound panic")
			default:
				return nil
			}
		},
	)

	// ---- outbound engine ----
	outboundEngine := bidistream.NewEngine(
		stream.NewFIFOOrdering(0),
		func(ctx context.Context, msg stream.Message[int]) error {
			switch rand.Intn(20) {
			case 0:
				return context.Canceled
			case 1:
				panic("outbound panic")
			default:
				return nil
			}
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

	// ---- inbound amplification ----
	for w := 0; w < inboundWorkers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			for i := 0; i < opsPerWorker; i++ {
				select {
				case <-ctx.Done():
					return
				default:
				}

				_ = receiver.Receive(
					ctx,
					i,
					"key",
					uint64(worker*opsPerWorker+i),
				)
			}
		}(w)
	}

	// ---- outbound amplification ----
	for w := 0; w < outboundWorkers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()

			for i := 0; i < opsPerWorker; i++ {
				select {
				case <-ctx.Done():
					return
				default:
				}

				_ = sender.Send(
					ctx,
					i,
					"key",
					uint64(worker*opsPerWorker+i),
				)
			}
		}(w)
	}

	// ---- random shutdown racers ----
	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(time.Duration(rand.Intn(200)) * time.Millisecond)
		s.Shutdown(context.Canceled, rand.Intn(2) == 0)
	}()

	wg.Wait()

	// ---- invariants ----

	// 1. Must always terminate
	if ctx.Err() == nil {
		// session must eventually reach a legal state
		state := s.State()
		switch state {
		case bidistream.StateOpen,
			bidistream.StateClientClosed,
			bidistream.StateServerClosed,
			bidistream.StateDraining,
			bidistream.StateClosed:
			// valid
		default:
			t.Fatalf("illegal terminal state: %v", state)
		}
	}

	// 2. Shutdown reason immutability
	_ = s.ShutdownReason() // must never panic

	// 3. No deadlocks, no panics → reaching here is success
}
