// Package ratelimit provides rate limiting for gRPC execution pipelines.
//
// Architecture follows the ports-and-adapters pattern:
//   - [Limiter] is the port (interface) that any rate limiting backend must satisfy
//   - [TokenBucket] is the built-in in-memory adapter (no external dependencies)
//   - [RedisSlidingWindow] is the distributed adapter using any Redis client
//
// In-Memory (Token Bucket):
//
//	limiter := ratelimit.NewTokenBucket(ratelimit.Config{
//	    Rate:     100,            // 100 requests
//	    Interval: time.Second,    // per second
//	    Burst:    150,            // burst up to 150
//	})
//
// Redis (Sliding Window):
//
//	// rdb implements ratelimit.RedisClient (e.g., go-redis v9)
//	limiter := ratelimit.NewRedisSlidingWindow(rdb, ratelimit.Config{
//	    Rate:     1000,
//	    Interval: time.Minute,
//	})
//
// Integration with GRIP pipelines:
//
//	u := unary.New(unary.WithRateLimiter(limiter))
package ratelimit

import irl "github.com/abhipray-cpu/grip/internal/ratelimit"

// Limiter is the port that all rate limiting backends must implement.
//
// Contract:
//   - Allow returns nil if the request is permitted
//   - Allow returns ErrRateLimited if rejected
//   - MUST be goroutine-safe
//   - MUST NOT block indefinitely
//   - MUST respect context cancellation
type Limiter = irl.Limiter

// Config defines the rate limiting parameters.
//
//	Config{Rate: 100, Interval: time.Second}  → 100 req/s
//	Config{Rate: 1000, Interval: time.Minute} → 1000 req/min
//	Config{Rate: 10, Burst: 50}               → 10 req/s, burst to 50
type Config = irl.Config

// RedisClient is the port that any Redis client library must implement
// to be used as a distributed rate limiting backend.
//
// This is deliberately minimal — only Eval is required, which every
// Redis client library provides (go-redis, redigo, radix, etc.).
type RedisClient = irl.RedisClient

// TokenBucket is an in-memory rate limiter using the token bucket algorithm.
// Suitable for single-instance deployments or per-node rate limiting.
type TokenBucket = irl.TokenBucket

// RedisSlidingWindow is a distributed rate limiter using Redis sorted sets.
// Suitable for multi-instance deployments sharing a Redis cluster.
type RedisSlidingWindow = irl.RedisSlidingWindow

// RedisSlidingWindowOption configures the Redis sliding window limiter.
type RedisSlidingWindowOption = irl.RedisSlidingWindowOption

// ErrRateLimited indicates a request was rejected due to rate limiting.
var ErrRateLimited = irl.ErrRateLimited

// IsRateLimited checks whether err is a rate-limiting rejection.
var IsRateLimited = irl.IsRateLimited

// NewTokenBucket creates an in-memory token bucket rate limiter.
//
//	limiter := ratelimit.NewTokenBucket(ratelimit.Config{
//	    Rate:     100,
//	    Interval: time.Second,
//	    Burst:    150,
//	})
func NewTokenBucket(cfg Config) *TokenBucket {
	return irl.NewTokenBucket(cfg)
}

// NewRedisSlidingWindow creates a Redis-backed sliding window rate limiter.
//
//	limiter := ratelimit.NewRedisSlidingWindow(redisClient, ratelimit.Config{
//	    Rate:     1000,
//	    Interval: time.Minute,
//	})
func NewRedisSlidingWindow(client RedisClient, cfg Config, opts ...RedisSlidingWindowOption) *RedisSlidingWindow {
	return irl.NewRedisSlidingWindow(client, cfg, opts...)
}

// WithKeyPrefix sets a prefix for all Redis keys used by the limiter.
// Default: "grip:rl:"
var WithKeyPrefix = irl.WithKeyPrefix
