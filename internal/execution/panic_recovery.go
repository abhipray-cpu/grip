package execution

import (
	"errors"
	"runtime/debug"

	ierrors "github.com/abhipray-cpu/grip/internal/errors"
)

// runSafely executes fn and converts panics into errors.
func runSafely(fn func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = wrapPanic(r)
		}
	}()
	return fn()
}

func wrapPanic(p any) error {
	var base error

	switch v := p.(type) {
	case error:
		base = v
	default:
		base = errors.New("panic occurred")
	}

	return ierrors.Wrap(
		ierrors.KindPanic,
		errors.New(base.Error()+"\n"+string(debug.Stack())),
	)
}
