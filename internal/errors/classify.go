package errors

import "errors"

// ============================
// Error Kind
// ============================

// Kind defines machine-readable error semantics.
type Kind int

const (
	KindUnknown Kind = iota
	KindAdmission
	KindCancellation
	KindDeadline
	KindShutdown
	KindExecution
	KindPanic
	KindPartial
)

// ============================
// Classification
// ============================

func Classify(err error) Kind {
	if err == nil {
		return KindUnknown
	}

	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}

	switch {
	case errors.Is(err, ErrAdmissionRejected),
		errors.Is(err, ErrAdmissionSignaled):
		return KindAdmission
	case errors.Is(err, ErrClientCanceled):
		return KindCancellation
	case errors.Is(err, ErrDeadlineExceeded):
		return KindDeadline
	case errors.Is(err, ErrServerShutdown):
		return KindShutdown
	case errors.Is(err, ErrPanicRecovered):
		return KindPanic
	case errors.Is(err, ErrPartialFailure),
		errors.Is(err, ErrInsufficientSuccess):
		return KindPartial

	default:
		return KindExecution
	}
}
