package test

import (
	"context"
	"errors"
	"testing"

	"github.com/abhipray-cpu/grip/bidistream"
	"github.com/abhipray-cpu/grip/internal/stream"
)

/*
===========================================================
 UNIT TESTS — StreamState (Monotonic FSM)
===========================================================

Rules:
- FSM must be path-dependent
- No teleporting state
- Tests must walk lifecycle legally
*/

// walkToState moves the StreamState to the desired state
// using ONLY legal monotonic transitions.
func walkToState(t *testing.T, s *bidistream.StreamState, target bidistream.State) {
	t.Helper()

	switch target {

	case bidistream.StateInit:
		return

	case bidistream.StateOpen:
		if !s.Transition(bidistream.StateInit, bidistream.StateOpen) {
			t.Fatalf("failed Init -> Open")
		}

	case bidistream.StateClientClosed:
		walkToState(t, s, bidistream.StateOpen)
		if !s.Transition(bidistream.StateOpen, bidistream.StateClientClosed) {
			t.Fatalf("failed Open -> ClientClosed")
		}

	case bidistream.StateServerClosed:
		walkToState(t, s, bidistream.StateOpen)
		if !s.Transition(bidistream.StateOpen, bidistream.StateServerClosed) {
			t.Fatalf("failed Open -> ServerClosed")
		}

	case bidistream.StateDraining:
		// choose one legal half-close path (server side)
		walkToState(t, s, bidistream.StateServerClosed)
		if !s.Transition(bidistream.StateServerClosed, bidistream.StateDraining) {
			t.Fatalf("failed ServerClosed -> Draining")
		}

	case bidistream.StateClosed:
		walkToState(t, s, bidistream.StateDraining)
		if !s.Transition(bidistream.StateDraining, bidistream.StateClosed) {
			t.Fatalf("failed Draining -> Closed")
		}

	default:
		t.Fatalf("unknown target state %v", target)
	}
}

// Scenario: valid and invalid monotonic state transitions
func TestStreamState_MonotonicTransitions(t *testing.T) {
	tests := []struct {
		name     string
		start    bidistream.State
		from     bidistream.State
		to       bidistream.State
		expected bool
	}{
		// ---- Valid forward transitions ----
		{"init_to_open", bidistream.StateInit, bidistream.StateInit, bidistream.StateOpen, true},
		{"open_to_client_closed", bidistream.StateOpen, bidistream.StateOpen, bidistream.StateClientClosed, true},
		{"open_to_server_closed", bidistream.StateOpen, bidistream.StateOpen, bidistream.StateServerClosed, true},
		{"client_closed_to_draining", bidistream.StateClientClosed, bidistream.StateClientClosed, bidistream.StateDraining, true},
		{"server_closed_to_draining", bidistream.StateServerClosed, bidistream.StateServerClosed, bidistream.StateDraining, true},
		{"draining_to_closed", bidistream.StateDraining, bidistream.StateDraining, bidistream.StateClosed, true},

		// ---- Invalid backward transitions ----
		{"open_to_init_invalid", bidistream.StateOpen, bidistream.StateOpen, bidistream.StateInit, false},
		{"client_closed_to_open_invalid", bidistream.StateClientClosed, bidistream.StateClientClosed, bidistream.StateOpen, false},
		{"server_closed_to_open_invalid", bidistream.StateServerClosed, bidistream.StateServerClosed, bidistream.StateOpen, false},

		// ---- Skipping states ----
		{"open_to_closed_invalid", bidistream.StateOpen, bidistream.StateOpen, bidistream.StateClosed, false},
		{"init_to_draining_invalid", bidistream.StateInit, bidistream.StateInit, bidistream.StateDraining, false},

		// ---- Terminal immutability ----
		{"closed_to_any_invalid", bidistream.StateClosed, bidistream.StateClosed, bidistream.StateOpen, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewStreamState()

			// Walk FSM legally to starting state
			if tt.start != bidistream.StateInit {
				walkToState(t, s, tt.start)
			}

			ok := s.Transition(tt.from, tt.to)

			if ok != tt.expected {
				t.Fatalf(
					"transition %v -> %v: expected %v, got %v",
					tt.from, tt.to, tt.expected, ok,
				)
			}

			if ok && s.Load() != tt.to {
				t.Fatalf("state mismatch: expected %v, got %v", tt.to, s.Load())
			}

			if !ok && s.Load() != tt.from {
				t.Fatalf("illegal transition mutated state: expected %v, got %v", tt.from, s.Load())
			}
		})
	}
}

// Scenario: invalid backward transitions are rejected
func TestStreamState_InvalidTransitionsRejected(t *testing.T) {
	tests := []struct {
		name  string
		start bidistream.State
		from  bidistream.State
		to    bidistream.State
	}{
		{
			name:  "closed_to_open",
			start: bidistream.StateClosed,
			from:  bidistream.StateClosed,
			to:    bidistream.StateOpen,
		},
		{
			name:  "draining_to_open",
			start: bidistream.StateDraining,
			from:  bidistream.StateDraining,
			to:    bidistream.StateOpen,
		},
		{
			name:  "client_closed_to_open",
			start: bidistream.StateClientClosed,
			from:  bidistream.StateClientClosed,
			to:    bidistream.StateOpen,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewStreamState()

			// Walk FSM legally to starting state
			if tt.start != bidistream.StateInit {
				walkToState(t, s, tt.start)
			}

			ok := s.Transition(tt.from, tt.to)

			if ok {
				t.Fatalf(
					"invalid transition %v -> %v unexpectedly succeeded",
					tt.from, tt.to,
				)
			}

			// State must remain unchanged
			if s.Load() != tt.from {
				t.Fatalf(
					"invalid transition mutated state: expected %v, got %v",
					tt.from, s.Load(),
				)
			}
		})
	}
}

// Scenario: terminal state is idempotent
func TestStreamState_TerminalIsIdempotent(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "close_called_multiple_times"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewStreamState()

			// Walk legally to terminal state
			walkToState(t, s, bidistream.StateClosed)

			// Attempt multiple invalid transitions out of terminal state
			attempts := []bidistream.State{
				bidistream.StateOpen,
				bidistream.StateClientClosed,
				bidistream.StateServerClosed,
				bidistream.StateDraining,
			}

			for _, to := range attempts {
				ok := s.Transition(bidistream.StateClosed, to)

				if ok {
					t.Fatalf(
						"terminal state transitioned to %v; expected idempotent failure",
						to,
					)
				}

				if s.Load() != bidistream.StateClosed {
					t.Fatalf(
						"terminal state mutated: expected %v, got %v",
						bidistream.StateClosed,
						s.Load(),
					)
				}
			}
		})
	}
}

/*
-----------------------------------------------------------
 Session Lifecycle Scenarios
-----------------------------------------------------------
*/

// Scenario: Open called exactly once
func TestSession_OpenOnce(t *testing.T) {
	tests := []struct {
		name           string
		openCalls      int
		expectedResult []bool
	}{
		{
			name:           "first_open_succeeds",
			openCalls:      1,
			expectedResult: []bool{true},
		},
		{
			name:           "second_open_fails",
			openCalls:      2,
			expectedResult: []bool{true, false},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())

			results := make([]bool, 0, tt.openCalls)

			for i := 0; i < tt.openCalls; i++ {
				results = append(results, s.Open())
			}

			if len(results) != len(tt.expectedResult) {
				t.Fatalf("unexpected number of results: got %d, want %d", len(results), len(tt.expectedResult))
			}

			for i := range results {
				if results[i] != tt.expectedResult[i] {
					t.Fatalf(
						"open call %d: expected %v, got %v",
						i+1,
						tt.expectedResult[i],
						results[i],
					)
				}
			}
		})
	}
}

// Scenario: client half-close semantics
func TestSession_ClientCloseSemantics(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(s *bidistream.Session)
		expectError bool
	}{
		{
			name: "client_close_while_open",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
			},
			expectError: false,
		},
		{
			name: "client_close_after_server_close",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
				if err := s.ServerClose(); err != nil {
					t.Fatalf("server close failed: %v", err)
				}
			},
			expectError: true,
		},
		{
			name: "client_close_after_shutdown",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
				s.Shutdown(context.Canceled, true)
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())

			tt.setup(s)

			err := s.ClientClose()

			if tt.expectError && err == nil {
				t.Fatalf("expected error, got nil")
			}

			if !tt.expectError && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// Scenario: server half-close semantics
func TestSession_ServerCloseSemantics(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(s *bidistream.Session)
		expectError bool
	}{
		{
			name: "server_close_while_open",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
			},
			expectError: false,
		},
		{
			name: "server_close_after_client_close",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
				if err := s.ClientClose(); err != nil {
					t.Fatalf("client close failed: %v", err)
				}
			},
			expectError: false, // client + server close transitions to draining
		},
		{
			name: "server_close_after_shutdown",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
				s.Shutdown(context.Canceled, true)
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())

			tt.setup(s)

			err := s.ServerClose()

			if tt.expectError && err == nil {
				t.Fatalf("expected error, got nil")
			}

			if !tt.expectError && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// Scenario: shutdown reason immutability
func TestSession_ShutdownReasonIsImmutable(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "first_shutdown_reason_wins"},
		{name: "subsequent_shutdowns_ignored"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())

			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			firstErr := errors.New("first failure")
			secondErr := errors.New("second failure")

			// First shutdown
			s.Shutdown(firstErr, true)

			// Subsequent shutdown attempts
			s.Shutdown(secondErr, true)
			s.Shutdown(context.Canceled, false)

			got := s.ShutdownReason()
			if got != firstErr {
				t.Fatalf(
					"shutdown reason mutated: expected %v, got %v",
					firstErr, got,
				)
			}
		})
	}
}

/*
-----------------------------------------------------------
 Admission Guard Scenarios
-----------------------------------------------------------
*/

// Scenario: inbound admission rules
func TestSession_AllowInbound(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(s *bidistream.Session)
		expectError bool
	}{
		{
			name: "allow_when_open",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
			},
			expectError: false,
		},
		{
			name: "allow_when_server_closed",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
				if err := s.ServerClose(); err != nil {
					t.Fatalf("server close failed: %v", err)
				}
			},
			expectError: false,
		},
		{
			name: "reject_when_client_closed",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
				if err := s.ClientClose(); err != nil {
					t.Fatalf("client close failed: %v", err)
				}
			},
			expectError: true,
		},
		{
			name: "reject_when_closed",
			setup: func(s *bidistream.Session) {
				if !s.Open() {
					t.Fatalf("failed to open session")
				}
				s.Shutdown(errors.New("fatal"), true)
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())

			tt.setup(s)

			err := s.AllowInbound()
			if tt.expectError && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tt.expectError && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func TestSession_AllowOutbound(t *testing.T) {
	tests := []struct {
		name        string
		setup       func(s *bidistream.Session)
		expectError bool
	}{
		{
			name: "allow_when_open",
			setup: func(s *bidistream.Session) {
				ok := s.Open()
				if !ok {
					t.Fatalf("failed to open session")
				}
			},
			expectError: false,
		},
		{
			name: "allow_when_client_closed",
			setup: func(s *bidistream.Session) {
				ok := s.Open()
				if !ok {
					t.Fatalf("failed to open session")
				}
				if err := s.ClientClose(); err != nil {
					t.Fatalf("client close failed: %v", err)
				}
			},
			expectError: false,
		},
		{
			name: "reject_when_server_closed",
			setup: func(s *bidistream.Session) {
				ok := s.Open()
				if !ok {
					t.Fatalf("failed to open session")
				}
				if err := s.ServerClose(); err != nil {
					t.Fatalf("server close failed: %v", err)
				}
			},
			expectError: true,
		},
		{
			name: "reject_when_closed",
			setup: func(s *bidistream.Session) {
				ok := s.Open()
				if !ok {
					t.Fatalf("failed to open session")
				}
				s.Shutdown(errors.New("terminal"), true)
			},
			expectError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())

			tt.setup(s)

			err := s.AllowOutbound()

			if tt.expectError && err == nil {
				t.Fatalf("expected error, got nil")
			}
			if !tt.expectError && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

/*
-----------------------------------------------------------
 Engine Scenarios
-----------------------------------------------------------
*/

// Scenario: engine delegates execution
func TestEngine_ProcessDelegation(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "single_execution"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				called   int
				gotValue int
				gotSeq   uint64
			)

			handler := func(ctx context.Context, msg stream.Message[int]) error {
				called++
				gotValue = msg.Payload
				gotSeq = msg.Meta.Sequence
				return nil
			}

			// Use NOOP ordering since admission is external in bidistream
			ordering := stream.NewFIFOOrdering(0)

			engine := bidistream.NewEngine(ordering, handler)

			msg := stream.NewMessage(context.Background(), 42, 99)

			err := engine.Process(context.Background(), msg)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if called != 1 {
				t.Fatalf("expected handler to be called once, got %d", called)
			}

			if gotValue != 42 {
				t.Fatalf("payload mismatch: expected 42, got %d", gotValue)
			}

			if gotSeq != 99 {
				t.Fatalf("sequence mismatch: expected 99, got %d", gotSeq)
			}
		})
	}
}

// Scenario: retry budget respected
func TestEngine_RetryBudget(t *testing.T) {
	tests := []struct {
		name        string
		maxAttempts int
		failUntil   int // handler fails until this attempt number
		wantCalls   int
		wantErr     bool
	}{
		{
			name:        "no_retries_when_disabled",
			maxAttempts: 0,
			failUntil:   1,
			wantCalls:   1,
			wantErr:     true,
		},
		{
			name:        "retry_until_max_attempts",
			maxAttempts: 3,
			failUntil:   3,
			wantCalls:   4, // attempt 0 + 3 retries
			wantErr:     false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls int

			handler := func(ctx context.Context, msg stream.Message[int]) error {
				calls++
				if msg.Meta.Attempt < tt.failUntil {
					return errors.New("handler failure")
				}
				return nil
			}

			ordering := stream.NewFIFOOrdering(0)
			engine := bidistream.NewEngine(ordering, handler)

			msg := stream.
				NewMessage(context.Background(), 1, 1).
				WithMaxAttempts(tt.maxAttempts)

			err := engine.Process(context.Background(), msg)

			if tt.wantErr && err == nil {
				t.Fatalf("expected error, got nil")
			}

			if !tt.wantErr && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if calls != tt.wantCalls {
				t.Fatalf(
					"handler call count mismatch: expected %d, got %d",
					tt.wantCalls, calls,
				)
			}
		})
	}
}

/*
-----------------------------------------------------------

	Receiver Scenarios

-----------------------------------------------------------
*/

type recordingOrdering struct {
	waitFn func(ctx context.Context, key string) (stream.ReleaseFunc, error)
}

func (r *recordingOrdering) Wait(ctx context.Context, key string) (stream.ReleaseFunc, error) {
	return r.waitFn(ctx, key)
}

func (r *recordingOrdering) Close() {}

type recordingBackpressure struct {
	acquireFn func(ctx context.Context) (any, error)
}

func (r *recordingBackpressure) Acquire(ctx context.Context) (any, error) {
	return r.acquireFn(ctx)
}

func (r *recordingBackpressure) Release(token any) {}

// Scenario: inbound admission ordering
func TestReceiver_AdmissionOrder(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "ordering_before_backpressure"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string

			// ---- Recording ordering resolver ----
			ordering := &recordingOrdering{
				waitFn: func(ctx context.Context, key string) (stream.ReleaseFunc, error) {
					calls = append(calls, "ordering")
					return func() {}, nil
				},
			}

			// ---- Recording backpressure controller ----
			backp := &recordingBackpressure{
				acquireFn: func(ctx context.Context) (any, error) {
					calls = append(calls, "backpressure")
					return struct{}{}, nil
				},
			}

			// ---- Minimal engine (no-op handler) ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					return nil
				},
			)

			session := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())
			if !session.Open() {
				t.Fatalf("failed to open session")
			}

			receiver := bidistream.NewReceiver(
				session,
				engine,
				ordering,
				backp,
			)

			err := receiver.Receive(context.Background(), 42, "key", 1)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if len(calls) != 2 {
				t.Fatalf("expected 2 admission calls, got %d: %v", len(calls), calls)
			}

			if calls[0] != "ordering" || calls[1] != "backpressure" {
				t.Fatalf("admission order violated: got %v", calls)
			}
		})
	}
}

// Scenario: inbound rejection propagation
func TestReceiver_AdmissionRejection(t *testing.T) {
	tests := []struct {
		name                      string
		orderingErr               error
		backpressureErr           error
		expectOrderingWait        bool
		expectOrderingRelease     bool
		expectBackpressureAcquire bool
	}{
		{
			name:                      "ordering_rejection",
			orderingErr:               errors.New("ordering reject"),
			expectOrderingWait:        true,
			expectOrderingRelease:     false,
			expectBackpressureAcquire: false,
		},
		{
			name:                      "backpressure_rejection",
			backpressureErr:           errors.New("backpressure reject"),
			expectOrderingWait:        true,
			expectOrderingRelease:     true,
			expectBackpressureAcquire: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var (
				orderWaitCalled    bool
				orderReleaseCalled bool
				backpCalled        bool
			)

			ordering := &recordingOrdering{
				waitFn: func(ctx context.Context, key string) (stream.ReleaseFunc, error) {
					orderWaitCalled = true
					if tt.orderingErr != nil {
						return nil, tt.orderingErr
					}
					return func() {
						orderReleaseCalled = true
					}, nil
				},
			}

			backp := &recordingBackpressure{
				acquireFn: func(ctx context.Context) (any, error) {
					backpCalled = true
					if tt.backpressureErr != nil {
						return nil, tt.backpressureErr
					}
					return struct{}{}, nil
				},
			}

			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					return nil
				},
			)

			session := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())
			if !session.Open() {
				t.Fatalf("failed to open session")
			}

			receiver := bidistream.NewReceiver(
				session,
				engine,
				ordering,
				backp,
			)

			err := receiver.Receive(context.Background(), 1, "key", 1)
			if err == nil {
				t.Fatalf("expected admission rejection error")
			}

			if !errors.Is(err, bidistream.ErrInboundAdmissionRejected) {
				t.Fatalf("unexpected error: %v", err)
			}

			if orderWaitCalled != tt.expectOrderingWait {
				t.Fatalf("ordering.Wait called = %v, expected %v", orderWaitCalled, tt.expectOrderingWait)
			}

			if orderReleaseCalled != tt.expectOrderingRelease {
				t.Fatalf("ordering.Release called = %v, expected %v", orderReleaseCalled, tt.expectOrderingRelease)
			}

			if backpCalled != tt.expectBackpressureAcquire {
				t.Fatalf("backpressure.Acquire called = %v, expected %v", backpCalled, tt.expectBackpressureAcquire)
			}
		})
	}
}

/*
-----------------------------------------------------------
 Sender Scenarios
-----------------------------------------------------------
*/

// fakeOrdering implements bidistream.OrderingResolver
type fakeOrdering struct {
	waitFn func(ctx context.Context, key string) (stream.ReleaseFunc, error)
}

func (f *fakeOrdering) Wait(ctx context.Context, key string) (stream.ReleaseFunc, error) {
	return f.waitFn(ctx, key)
}

func (f *fakeOrdering) Close() {}

// fakeBackpressure implements bidistream.BackpressureController
type fakeBackpressure struct {
	acquireFn func(ctx context.Context) (any, error)
}

func (f *fakeBackpressure) Acquire(ctx context.Context) (any, error) {
	return f.acquireFn(ctx)
}

func (f *fakeBackpressure) Release(token any) {}

// Scenario: outbound admission ordering
func TestSender_AdmissionOrder(t *testing.T) {
	tests := []struct {
		name string
	}{
		{name: "ordering_before_backpressure"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// ---- instrumentation flags ----
			orderingCalled := false
			backpressureCalled := false

			// ---- fake ordering resolver ----
			ordering := &fakeOrdering{
				waitFn: func(ctx context.Context, key string) (stream.ReleaseFunc, error) {
					orderingCalled = true

					// backpressure MUST NOT have been called yet
					if backpressureCalled {
						t.Fatalf("backpressure called before ordering")
					}

					return stream.ReleaseFunc(func() {}), nil
				},
			}

			// ---- fake backpressure controller ----
			backpressure := &fakeBackpressure{
				acquireFn: func(ctx context.Context) (any, error) {
					backpressureCalled = true

					// ordering MUST already have been called
					if !orderingCalled {
						t.Fatalf("backpressure called before ordering")
					}

					return struct{}{}, nil
				},
			}

			// ---- minimal engine ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) error {
					return nil
				},
			)

			// ---- session ----
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- sender under test ----
			sender := bidistream.NewSender(
				s,
				engine,
				ordering,
				backpressure,
			)

			err := sender.Send(context.Background(), 1, "key", 1)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if !orderingCalled {
				t.Fatalf("ordering was not called")
			}
			if !backpressureCalled {
				t.Fatalf("backpressure was not called")
			}
		})
	}
}

// Scenario: outbound failure is terminal
func TestSender_FailureIsTerminal(t *testing.T) {
	tests := []struct {
		name        string
		handlerFn   func(ctx context.Context, msg stream.Message[int]) error
		expectPanic bool
	}{
		{
			name: "handler_error_terminates_session",
			handlerFn: func(ctx context.Context, msg stream.Message[int]) error {
				return errors.New("handler error")
			},
			expectPanic: false,
		},
		{
			name: "panic_terminates_session",
			handlerFn: func(ctx context.Context, msg stream.Message[int]) error {
				panic("boom")
			},
			expectPanic: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// ---- engine ----
			engine := bidistream.NewEngine(
				stream.NewFIFOOrdering(0),
				func(ctx context.Context, msg stream.Message[int]) (err error) {
					if tt.expectPanic {
						defer func() {
							if r := recover(); r != nil {
								err = bidistream.ErrPanicRecovered
							}
						}()
					}
					return tt.handlerFn(ctx, msg)
				},
			)

			// ---- session ----
			s := bidistream.NewSession(context.Background(), bidistream.DefaultOptions())
			if !s.Open() {
				t.Fatalf("failed to open session")
			}

			// ---- sender ----
			sender := bidistream.NewSender(
				s,
				engine,
				&fakeOrdering{
					waitFn: func(ctx context.Context, key string) (stream.ReleaseFunc, error) {
						return stream.ReleaseFunc(func() {}), nil
					},
				},
				&fakeBackpressure{
					acquireFn: func(ctx context.Context) (any, error) {
						return struct{}{}, nil
					},
				},
			)

			// ---- first send (expected failure) ----
			err := sender.Send(context.Background(), 1, "key", 1)
			if err == nil {
				t.Fatalf("expected error from sender")
			}

			// ---- session must be terminal ----
			if s.State() != bidistream.StateClosed {
				t.Fatalf(
					"session not terminated after outbound failure, state=%v",
					s.State(),
				)
			}

			// ---- further sends must be rejected ----
			err = sender.Send(context.Background(), 2, "key", 2)
			if err == nil {
				t.Fatalf("expected rejection after terminal failure")
			}
		})
	}
}
