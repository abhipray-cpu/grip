package stream

import "context"

type Supervisor[T any] struct {
	handler Handler[T]
}

// Handler processes a single message.
// It MUST:
// - respect ctx.Done()
// - be idempotent per attempt if possible
// - return nil on success, error on failure
type Handler[T any] func(ctx context.Context, message Message[T]) error

// NewSupervisor constructs a stream supervisor.
func NewSupervisor[T any](handler Handler[T]) *Supervisor[T] {
	if handler == nil {
		panic("stream: nil handler")
	}
	return &Supervisor[T]{handler: handler}
}

func (s *Supervisor[T]) Execute(
	ctx context.Context,
	message Message[T],
) (err error) {

	runCtx := ctx
	if message.Ctx != nil {
		runCtx = message.Ctx
	}

	for {
		// Respect cancellation
		if runCtx.Err() != nil {
			return runCtx.Err()
		}

		// ---- PANIC BOUNDARY (critical) ----
		func() {
			defer func() {
				if r := recover(); r != nil {
					err = ErrPanicRecovered
				}
			}()

			err = s.handler(runCtx, message)
		}()

		// Panic recovered → terminal error
		if err == ErrPanicRecovered {
			return err
		}

		// Success
		if err == nil {
			return nil
		}

		// Retry decision
		if !message.CanRetry() {
			return err
		}

		message = message.NextAttempt()
	}
}
