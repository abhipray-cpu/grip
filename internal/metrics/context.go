package metrics

import "context"

/*
=================================================

	Context helpers

=================================================

Metrics often need request-scoped data:
- request_id
- trace_id
- span
- tenant
- shard

This file provides a SINGLE, typed entry point.

Metrics implementations (Prometheus / OTel) may
choose to read from context — core code never does.
*/

type contextKey struct{}

type ContextData struct {
	Labels map[string]string
}

// WithContext attaches metric metadata to context.
func WithContext(ctx context.Context, data ContextData) context.Context {
	return context.WithValue(ctx, contextKey{}, data)
}

// FromContext extracts metric metadata if present.
func FromContext(ctx context.Context) (ContextData, bool) {
	data, ok := ctx.Value(contextKey{}).(ContextData)
	return data, ok
}
