// Package ratelimit provides rate limiting primitives for gRPC execution pipelines.
//
// Architecture follows ports-and-adapters:
//   - Limiter is the port (interface) that any backend must satisfy
//   - TokenBucket is the in-memory adapter (no external dependencies)
//   - Redis adapter is available via the ratelimit/redislimiter sub-package
package ratelimit

import (
	"context"
	"errors"
	"time"
)

// ============================
// Port (Interface)
// ============================

// Limiter is the port that all rate limiting backends must implement.
//
// Contract:
//   - Allow returns nil if the request is permitted
//   - Allow returns ErrRateLimited if the request is rejected
//   - Allow MUST be goroutine-safe
//   - Allow MUST NOT block indefinitely
//   - Allow MUST respect context cancellation
type Limiter interface {
	// Allow checks whether a request identified by key is permitted.
	// An empty key applies global rate limiting.
	Allow(ctx context.Context, key string) error

	// AllowN checks whether n requests for key are permitted.
	AllowN(ctx context.Context, key string, n int) error
}

// ============================
// Errors
// ============================

// ErrRateLimited indicates a request was rejected due to rate limiting.
var ErrRateLimited = errors.New("rate limited")

// IsRateLimited checks whether err is a rate-limiting rejection.
func IsRateLimited(err error) bool {
	return errors.Is(err, ErrRateLimited)
}

// ============================
// Configuration
// ============================

// Config defines the rate limiting parameters.
type Config struct {
	// Rate is the number of requests permitted per Interval.
	Rate int

	// Interval is the time window for the rate.
	// Defaults to 1 second if zero.
	Interval time.Duration

	// Burst is the maximum number of requests allowed in a single burst.
	// Defaults to Rate if zero.
	Burst int
}

// Validate ensures configuration is sound.
func (c *Config) Validate() error {
	if c.Rate <= 0 {
		return errors.New("ratelimit: rate must be positive")
	}
	if c.Interval < 0 {
		return errors.New("ratelimit: interval must be non-negative")
	}
	if c.Burst < 0 {
		return errors.New("ratelimit: burst must be non-negative")
	}
	return nil
}

// normalize fills defaults.
func (c *Config) normalize() {
	if c.Interval == 0 {
		c.Interval = time.Second
	}
	if c.Burst == 0 {
		c.Burst = c.Rate
	}
}
