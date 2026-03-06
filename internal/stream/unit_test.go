package stream

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestMessage_NewMessage_Defaults(t *testing.T) {
	msg := NewMessage(context.Background(), "data", 42)

	if msg.Meta.Attempt != 0 {
		t.Fatalf("expected attempt=0")
	}
	if msg.Meta.MaxAttempts != 0 {
		t.Fatalf("expected maxAttempts=0")
	}
	if msg.Meta.Sequence != 42 {
		t.Fatalf("sequence mismatch")
	}
}

func TestMessage_WithOrderingKey(t *testing.T) {
	msg := NewMessage(context.Background(), "x", 1)
	msg2 := msg.WithOrderingKey("key")

	if msg.Meta.OrderingKey != "" {
		t.Fatalf("original mutated")
	}
	if msg2.Meta.OrderingKey != "key" {
		t.Fatalf("key not set")
	}
}

func TestMessage_WithMaxAttempts(t *testing.T) {
	tests := []struct {
		in   int
		want int
	}{
		{-1, 0},
		{0, 0},
		{3, 3},
	}

	for _, tt := range tests {
		msg := NewMessage(context.Background(), "x", 1).
			WithMaxAttempts(tt.in)

		if msg.Meta.MaxAttempts != tt.want {
			t.Fatalf("got %d want %d", msg.Meta.MaxAttempts, tt.want)
		}
	}
}

func TestMessage_NextAttempt(t *testing.T) {
	msg := NewMessage(context.Background(), "x", 1)
	msg2 := msg.NextAttempt()

	if msg.Meta.Attempt != 0 {
		t.Fatalf("original mutated")
	}
	if msg2.Meta.Attempt != 1 {
		t.Fatalf("attempt not incremented")
	}
}

func TestMessage_CanRetry(t *testing.T) {
	tests := []struct {
		attempt int
		max     int
		want    bool
	}{
		{0, 0, false},
		{0, 1, true},
		{1, 1, false},
		{1, 2, true},
	}

	for _, tt := range tests {
		msg := NewMessage(context.Background(), "x", 1)
		msg.Meta.Attempt = tt.attempt
		msg.Meta.MaxAttempts = tt.max

		if msg.CanRetry() != tt.want {
			t.Fatalf(
				"attempt=%d max=%d expected %v",
				tt.attempt, tt.max, tt.want,
			)
		}
	}
}

type fakeOrdering struct {
	waitFn func(ctx context.Context) (ReleaseFunc, error)
	closed atomic.Bool
}

func (f *fakeOrdering) Wait(ctx context.Context) (ReleaseFunc, error) {
	return f.waitFn(ctx)
}

func (f *fakeOrdering) Close() {
	f.closed.Store(true)
}

type fakeSupervisor[T any] struct {
	calls int32
	err   error
}

func (f *fakeSupervisor[T]) Execute(ctx context.Context, msg Message[T]) error {
	atomic.AddInt32(&f.calls, 1)
	return f.err
}

func TestNewEngine_PanicsOnNilOrdering(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatalf("expected panic on nil ordering")
		}
	}()

	NewEngine(nil, func(context.Context, Message[int]) error {
		return nil
	})
}

func TestEngine_Process_OrderingReject(t *testing.T) {
	want := errors.New("rejected")

	o := &fakeOrdering{
		waitFn: func(ctx context.Context) (ReleaseFunc, error) {
			return nil, want
		},
	}

	e := &Engine[int]{
		ordering: o,
		supervisor: NewSupervisor(func(context.Context, Message[int]) error {
			t.Fatalf("supervisor should not be called")
			return nil
		}),
	}

	err := e.Process(context.Background(), Message[int]{})
	if err != want {
		t.Fatalf("expected %v got %v", want, err)
	}
}

func TestEngine_Process_ReleaseAlwaysCalled(t *testing.T) {
	var released atomic.Bool

	o := &fakeOrdering{
		waitFn: func(ctx context.Context) (ReleaseFunc, error) {
			return func() {
				released.Store(true)
			}, nil
		},
	}

	e := NewEngine(o, func(context.Context, Message[int]) error {
		return nil
	})

	err := e.Process(context.Background(), Message[int]{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if !released.Load() {
		t.Fatalf("release was not called")
	}
}

func TestEngine_Process_ReleaseCalledOnSupervisorError(t *testing.T) {
	var released atomic.Bool
	want := errors.New("boom")

	o := &fakeOrdering{
		waitFn: func(ctx context.Context) (ReleaseFunc, error) {
			return func() {
				released.Store(true)
			}, nil
		},
	}

	e := NewEngine(o, func(context.Context, Message[int]) error {
		return want
	})

	err := e.Process(context.Background(), Message[int]{})
	if err != want {
		t.Fatalf("expected %v got %v", want, err)
	}

	if !released.Load() {
		t.Fatalf("release was not called on error")
	}
}

func TestEngine_Close_ClosesOrdering(t *testing.T) {
	o := &fakeOrdering{
		waitFn: func(ctx context.Context) (ReleaseFunc, error) {
			return func() {}, nil
		},
	}

	e := NewEngine(o, func(context.Context, Message[int]) error {
		return nil
	})

	e.Close()

	if !o.closed.Load() {
		t.Fatalf("ordering.Close was not called")
	}
}
