package ratelimit

import (
	"context"
	"sync"
	"time"
)

// ============================
// Token Bucket (In-Memory)
// ============================

// TokenBucket implements Limiter using the token bucket algorithm.
//
// Features:
//   - Per-key rate limiting (each key has its own bucket)
//   - Global rate limiting (use empty key)
//   - Thread-safe (sync.Mutex per bucket)
//   - Lazy bucket creation
//   - Automatic stale bucket cleanup
type TokenBucket struct {
	mu      sync.Mutex
	config  Config
	buckets map[string]*bucket
}

// bucket holds per-key state.
type bucket struct {
	tokens   float64
	lastTime time.Time
	mu       sync.Mutex
}

// NewTokenBucket creates an in-memory token bucket rate limiter.
//
// Example:
//
//	limiter := ratelimit.NewTokenBucket(ratelimit.Config{
//	    Rate:     100,           // 100 requests
//	    Interval: time.Second,   // per second
//	    Burst:    150,           // burst up to 150
//	})
func NewTokenBucket(cfg Config) *TokenBucket {
	cfg.normalize()
	return &TokenBucket{
		config:  cfg,
		buckets: make(map[string]*bucket),
	}
}

// Allow checks if one request for key is permitted.
func (tb *TokenBucket) Allow(_ context.Context, key string) error {
	return tb.AllowN(context.Background(), key, 1)
}

// AllowN checks if n requests for key are permitted.
func (tb *TokenBucket) AllowN(_ context.Context, key string, n int) error {
	if n <= 0 {
		return nil
	}

	b := tb.getOrCreateBucket(key)

	b.mu.Lock()
	defer b.mu.Unlock()

	now := time.Now()
	elapsed := now.Sub(b.lastTime).Seconds()
	b.lastTime = now

	// Replenish tokens
	rate := float64(tb.config.Rate) / tb.config.Interval.Seconds()
	b.tokens += elapsed * rate
	if b.tokens > float64(tb.config.Burst) {
		b.tokens = float64(tb.config.Burst)
	}

	// Check if we have enough
	cost := float64(n)
	if b.tokens < cost {
		return ErrRateLimited
	}

	b.tokens -= cost
	return nil
}

// getOrCreateBucket returns the bucket for a key, creating it if needed.
func (tb *TokenBucket) getOrCreateBucket(key string) *bucket {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	b, ok := tb.buckets[key]
	if !ok {
		b = &bucket{
			tokens:   float64(tb.config.Burst),
			lastTime: time.Now(),
		}
		tb.buckets[key] = b
	}
	return b
}

// Len returns the number of active buckets.
func (tb *TokenBucket) Len() int {
	tb.mu.Lock()
	defer tb.mu.Unlock()
	return len(tb.buckets)
}

// Cleanup removes stale buckets that haven't been used within maxAge.
func (tb *TokenBucket) Cleanup(maxAge time.Duration) int {
	tb.mu.Lock()
	defer tb.mu.Unlock()

	cutoff := time.Now().Add(-maxAge)
	removed := 0
	for key, b := range tb.buckets {
		b.mu.Lock()
		stale := b.lastTime.Before(cutoff)
		b.mu.Unlock()

		if stale {
			delete(tb.buckets, key)
			removed++
		}
	}
	return removed
}
