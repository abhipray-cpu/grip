package execution

import (
	"sync/atomic"

	"github.com/abhipray-cpu/grip/internal/admission"
)

// guard releases admission capacity safely.
type guard struct {
	ctrl     *admission.Controller
	acquired bool
	released atomic.Bool
}

func newGuard(ctrl *admission.Controller, acquired bool) *guard {
	return &guard{
		ctrl:     ctrl,
		acquired: acquired,
	}
}

// Release is idempotent and panic-safe.
func (g *guard) Release() {
	if !g.released.CompareAndSwap(false, true) {
		return
	}
	g.ctrl.Done(g.acquired)
}
