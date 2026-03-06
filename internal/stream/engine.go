package stream

import "context"

// Engine coordinates ordering admission and supervised execution.
type Engine[T any] struct {
	ordering   OrderingPolicy
	supervisor *Supervisor[T]
}

func NewEngine[T any](
	ordering OrderingPolicy,
	handler Handler[T],
) *Engine[T] {
	if ordering == nil {
		panic("stream: nil ordering policy")
	}

	return &Engine[T]{
		ordering:   ordering,
		supervisor: NewSupervisor(handler),
	}
}

func (e *Engine[T]) Process(
	ctx context.Context,
	message Message[T],
) error {

	// Admission / ordering
	release, err := e.ordering.Wait(ctx)
	if err != nil {
		return err
	}
	defer release()

	// Delegate execution to supervisor
	return e.supervisor.Execute(ctx, message)
}

// Close prevents further admissions.
func (e *Engine[T]) Close() {
	e.ordering.Close()
}
