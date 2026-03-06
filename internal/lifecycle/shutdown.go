package lifecycle

import (
	"context"
	"sync"
	"time"

	"github.com/abhipray-cpu/grip/core"
)

type Shutdown struct {
	once sync.Once

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	reason core.CancellationSource

	hooks []ShutdownHook
}

type ShutdownHook func(ctx context.Context)

func NewShutdown() *Shutdown {
	ctx, cancel := context.WithCancel(context.Background())
	return &Shutdown{
		ctx:    ctx,
		cancel: cancel,
	}
}

func (s *Shutdown) Initiate(
	source core.CancellationSource,
	timeout time.Duration,
) {
	s.once.Do(func() {
		// Record reason
		s.mu.Lock()
		s.reason = source
		s.mu.Unlock()

		// Cancel global context immediately
		s.cancel()

		// Prepare hook execution context
		ctx := context.Background()
		if timeout > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, timeout)
			defer cancel()
		}

		// Execute hooks (LIFO)
		for i := len(s.hooks) - 1; i >= 0; i-- {
			func(h ShutdownHook) {
				defer func() {
					_ = recover() // hooks must never crash shutdown
				}()
				select {
				case <-ctx.Done():
					return
				default:
					h(ctx)
				}
			}(s.hooks[i])
		}
	})
}

// RegisterHook registers a shutdown hook.
//
// Panics if hook is nil.
// Registration order defines shutdown order (LIFO).
func (s *Shutdown) RegisterHook(h ShutdownHook) {
	if h == nil {
		panic("lifecycle: nil ShutdownHook")
	}
	s.hooks = append(s.hooks, h)
}

// Context returns the global shutdown context.
func (s *Shutdown) Context() context.Context {
	return s.ctx
}

// IsShuttingDown reports whether shutdown has started.
func (s *Shutdown) IsShuttingDown() bool {
	return s.ctx.Err() != nil
}

// Reason returns the shutdown reason.
// If shutdown has not started, SourceUnknown is returned.
func (s *Shutdown) Reason() core.CancellationSource {
	s.mu.Lock()
	defer s.mu.Unlock()

	if !s.IsShuttingDown() {
		return core.SourceUnknown
	}
	return s.reason
}

// BeginShutdown implements core.ShutdownCoordinator
func (s *Shutdown) BeginShutdown() {
	s.Initiate(core.SourceServerShutdown, 0)
}

// Done implements core.ShutdownCoordinator
func (s *Shutdown) Done() <-chan struct{} {
	return s.ctx.Done()
}
