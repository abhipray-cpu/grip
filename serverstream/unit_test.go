package serverstream

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/abhipray-cpu/grip/internal/admission"
	"github.com/abhipray-cpu/grip/internal/lifecycle"
	"github.com/abhipray-cpu/grip/internal/metrics"
	"github.com/abhipray-cpu/grip/supervisor"
)

////////////////////////////////////////////////////////////
// options.go — Config + Validation
////////////////////////////////////////////////////////////

func TestOptions_Config(t *testing.T) {
	tests := []struct {
		name   string
		opts   []Option
		verify func(t *testing.T, cfg *Config)
	}{
		{
			name: "default_config",
			opts: nil,
			verify: func(t *testing.T, cfg *Config) {
				if cfg.AdmissionLimiter == nil {
					t.Fatal("expected AdmissionLimiter")
				}
				if cfg.Shutdown == nil {
					t.Fatal("expected Shutdown")
				}
				if cfg.MetricsSink == nil {
					t.Fatal("expected MetricsSink")
				}
				if cfg.Name == "" {
					t.Fatal("expected Name")
				}
			},
		},
		{
			name: "with_name",
			opts: []Option{WithName("test")},
			verify: func(t *testing.T, cfg *Config) {
				if cfg.Name != "test" {
					t.Fatalf("expected name=test got=%s", cfg.Name)
				}
			},
		},
		{
			name: "with_limiter",
			opts: []Option{WithAdmissionLimiter(admission.NewLimiter(5))},
			verify: func(t *testing.T, cfg *Config) {
				if cfg.AdmissionLimiter == nil {
					t.Fatal("limiter not set")
				}
			},
		},
		{
			name: "with_shutdown",
			opts: []Option{WithShutdown(lifecycle.NewShutdown())},
			verify: func(t *testing.T, cfg *Config) {
				if cfg.Shutdown == nil {
					t.Fatal("shutdown not set")
				}
			},
		},
		{
			name: "with_supervisor_policy",
			opts: []Option{
				WithSupervisorPolicy(supervisor.SupervisorPolicy{}),
			},
			verify: func(t *testing.T, cfg *Config) {},
		},
		{
			name: "with_metrics",
			opts: []Option{WithMetricsSink(metrics.Noop())},
			verify: func(t *testing.T, cfg *Config) {
				if cfg.MetricsSink == nil {
					t.Fatal("metrics not set")
				}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := buildConfig(tt.opts...)
			tt.verify(t, cfg)
		})
	}
}

func TestOptions_InvalidConfig_Panics(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
	}{
		{"nil_shutdown", []Option{WithShutdown(nil)}},
		{"nil_limiter", []Option{WithAdmissionLimiter(nil)}},
		{"nil_metrics", []Option{WithMetricsSink(nil)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			defer func() {
				if r := recover(); r == nil {
					t.Fatal("expected panic")
				}
			}()
			_ = buildConfig(tt.opts...)
		})
	}
}

////////////////////////////////////////////////////////////
// metrics.go — Hook Binding
////////////////////////////////////////////////////////////

func TestMetrics_Binding(t *testing.T) {
	hooks := bindMetricsSink(metrics.Noop())
	// only invariant we care about: does not panic and returns usable hooks
	_ = hooks
}

func TestMetrics_PanicSafety(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panic escaped: %v", r)
		}
	}()

	_ = bindMetricsSink(metrics.Noop())
}

////////////////////////////////////////////////////////////
// stream.go — Stream Semantics
////////////////////////////////////////////////////////////

type fakeServerStream struct {
	mu   sync.Mutex
	msgs []any
	ctx  context.Context
}

func (f *fakeServerStream) Context() context.Context { return f.ctx }
func (f *fakeServerStream) SendMsg(m any) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgs = append(f.msgs, m)
	return nil
}
func (f *fakeServerStream) RecvMsg(any) error { return nil }
func (f *fakeServerStream) SendHeader(metadata.MD) error {
	return nil
}
func (f *fakeServerStream) SetHeader(metadata.MD) error {
	return nil
}
func (f *fakeServerStream) SetTrailer(metadata.MD) {}

// MsgCount returns the number of sent messages in a race-safe way.
func (f *fakeServerStream) MsgCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.msgs)
}

var _ grpc.ServerStream = (*fakeServerStream)(nil)

func TestStream_Basic(t *testing.T) {
	ctx := context.Background()
	fs := &fakeServerStream{ctx: ctx}
	s := NewStream(ctx, fs)

	if s.Context() != ctx {
		t.Fatal("context mismatch")
	}

	if err := s.Send("msg"); err != nil {
		t.Fatalf("send failed: %v", err)
	}

	s.Close()

	if err := s.Send("after-close"); err == nil {
		t.Fatal("expected error after close")
	}

	// idempotent close
	s.Close()
}

func TestStream_ContextBehavior(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	fs := &fakeServerStream{ctx: ctx}
	s := NewStream(ctx, fs)

	if err := s.Send("msg"); err == nil {
		t.Fatal("expected context error")
	}
}

func TestStream_ConcurrencySafety(t *testing.T) {
	ctx := context.Background()
	fs := &fakeServerStream{ctx: ctx}
	s := NewStream(ctx, fs)

	var wg sync.WaitGroup

	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = s.Send("msg")
		}()
	}

	wg.Add(1)
	go func() {
		defer wg.Done()
		time.Sleep(time.Millisecond)
		s.Close()
	}()

	wg.Wait()
}
