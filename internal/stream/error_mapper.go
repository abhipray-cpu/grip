package stream

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/abhipray-cpu/grip/core"
	ierrors "github.com/abhipray-cpu/grip/internal/errors"
)

/*
===========================================================
 Error Mapping — Unified across all streams
===========================================================

Purpose:
  Map execution errors to gRPC status codes consistently
  across unary, server streaming, client streaming, and
  bidirectional streaming.

Invariant:
  All streams must use the same error mapping logic.
  This file is the ONLY place that maps errors to gRPC codes.

Contract:
  - All execution errors are classified
  - Classification determines gRPC code
  - No stream-specific logic (stream-specific handling in interceptors)

Error Classification Priority:
  1. Admission rejection        → ResourceExhausted (capacity exceeded)
  2. Server shutdown            → Unavailable (server not accepting or stream closed)
  3. Context cancellation       → Canceled (client or deadline)
  4. Other errors               → Unknown (handler error, panic, timeout)
*/

// ErrorToGRPCCode converts an execution error to a gRPC status code.
//
// This is the authoritative mapping for all streams. No stream should
// implement its own error-to-code logic.
//
// Args:
//
//	ctx  - execution context (to check cancellation source)
//	err  - execution error (may be nil)
//
// Returns: gRPC status code (never panics)
func ErrorToGRPCCode(ctx context.Context, err error) codes.Code {
	if err == nil {
		return codes.OK
	}

	// ----------------------------
	// 1. Admission rejection (capacity exceeded)
	// ----------------------------
	if errors.Is(err, ierrors.ErrAdmissionRejected) || errors.Is(err, ierrors.ErrAdmissionSignaled) {
		return codes.ResourceExhausted
	}

	// ----------------------------
	// 2. Server shutdown or stream closed (not accepting new work)
	// ----------------------------
	if errors.Is(err, ierrors.ErrServerShutdown) {
		return codes.Unavailable
	}
	source := core.CancellationSourceOf(ctx)
	if source == core.SourceServerShutdown {
		return codes.Unavailable
	}

	// ----------------------------
	// 3. Context cancellation (client or deadline)
	// ----------------------------
	if errors.Is(err, context.Canceled) {
		return codes.Canceled
	}

	// ----------------------------
	// 4. All other errors (handler error, panic, timeout, etc.)
	// ----------------------------
	return codes.Unknown
}

// ErrorToGRPCStatus converts an execution error to a complete gRPC status.
//
// Convenience wrapper that includes the error message.
func ErrorToGRPCStatus(ctx context.Context, err error) *status.Status {
	code := ErrorToGRPCCode(ctx, err)

	if err != nil {
		return status.New(code, err.Error())
	}

	return status.New(code, "")
}

/*
===========================================================
 Validation Helpers
===========================================================
*/

// IsAdmissionRejection returns true if error is admission rejection.
func IsAdmissionRejection(err error) bool {
	return errors.Is(err, ierrors.ErrAdmissionRejected)
}

// IsServerShutdown returns true if cancellation source is server shutdown.
func IsServerShutdown(ctx context.Context) bool {
	return core.CancellationSourceOf(ctx) == core.SourceServerShutdown
}

// IsContextCanceled returns true if error is context cancellation.
func IsContextCanceled(err error) bool {
	return errors.Is(err, context.Canceled)
}
