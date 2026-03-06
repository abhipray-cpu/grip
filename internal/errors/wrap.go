package errors

// ============================
// Wrapping Helpers
// ============================

// Wrap attaches semantics meaning to an error.
func Wrap(kind Kind, err error) error {
	if err == nil {
		return nil
	}

	return &Error{
		Kind: kind,
		Err:  err,
	}
}

// WrapIfNeeded avoids double-wrapping.
func WrapIfNeeded(kind Kind, err error) error {
	if err == nil {
		return nil
	}

	if _, ok := err.(*Error); ok {
		return err
	}

	return Wrap(kind, err)
}
