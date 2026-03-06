package admission

import "errors"

// ============================
// Admission Errors
// ============================

// ErrAdmissionRejected indicates execution was not admitted
// and MUST NOT proceed.
var ErrAdmissionRejected = errors.New("admisson rejected")

// ErrAdmissionSignaled indicates execution was admitted
// but an explicit admission failure signal must be surfaces
// to the caller(soft admission).
var ErrAdmissionSignaled = errors.New("admission signalled")

// ============================
// Helpers
// ============================

// IsRejected returns true if the error represents
// a hard admission rejection.
func IsRejected(err error) bool {
	return errors.Is(err, ErrAdmissionRejected)
}

// IsSignaled returns true if the error represents
// a soft admission signal.
func IsSignaled(err error) bool {
	return errors.Is(err, ErrAdmissionSignaled)
}
