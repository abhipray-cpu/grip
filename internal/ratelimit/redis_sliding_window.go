package ratelimit

import (
	"context"
	"time"
)

// ============================
// Redis Port (Adapter Interface)
// ============================

// RedisClient is the port that any Redis client library must implement
// to be used as a rate limiting backend.
//
// This is deliberately minimal — it requires only EVALSHA / EVAL
// functionality, which every Redis client provides.
//
// Compatible with:
//   - go-redis/redis (v9)
//   - gomodule/redigo
//   - mediocregopher/radix
//   - Any custom implementation
type RedisClient interface {
	// Eval runs a Lua script on the Redis server.
	// keys are the KEYS arguments, args are the ARGV arguments.
	// Returns the script result or an error.
	Eval(ctx context.Context, script string, keys []string, args ...any) (any, error)
}

// ============================
// Redis Sliding Window Limiter
// ============================

// RedisSlidingWindow implements Limiter using a Redis-backed sliding window.
//
// Algorithm:
//   - Uses a sorted set per key with timestamps as scores
//   - Removes entries outside the window
//   - Counts entries within the window
//   - Adds new entry if under the limit
//   - All done atomically via Lua script
//
// This provides precise sliding window rate limiting suitable for
// distributed systems where multiple instances share a Redis cluster.
type RedisSlidingWindow struct {
	client    RedisClient
	config    Config
	keyPrefix string
}

// RedisSlidingWindowOption configures the Redis sliding window limiter.
type RedisSlidingWindowOption func(*RedisSlidingWindow)

// WithKeyPrefix sets a prefix for all Redis keys used by this limiter.
// Default: "grip:rl:"
func WithKeyPrefix(prefix string) RedisSlidingWindowOption {
	return func(r *RedisSlidingWindow) {
		r.keyPrefix = prefix
	}
}

// NewRedisSlidingWindow creates a Redis-backed sliding window rate limiter.
//
// Example with go-redis:
//
//	rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
//	limiter := ratelimit.NewRedisSlidingWindow(rdb, ratelimit.Config{
//	    Rate:     100,
//	    Interval: time.Second,
//	})
func NewRedisSlidingWindow(client RedisClient, cfg Config, opts ...RedisSlidingWindowOption) *RedisSlidingWindow {
	cfg.normalize()
	r := &RedisSlidingWindow{
		client:    client,
		config:    cfg,
		keyPrefix: "grip:rl:",
	}
	for _, opt := range opts {
		opt(r)
	}
	return r
}

// slidingWindowScript is the Lua script for atomic sliding window rate limiting.
//
// KEYS[1] = the rate limit key
// ARGV[1] = current timestamp in microseconds
// ARGV[2] = window size in microseconds
// ARGV[3] = max requests in window
// ARGV[4] = number of requests to add
// ARGV[5] = TTL in seconds for the key
//
// Returns 1 if allowed, 0 if rejected.
const slidingWindowScript = `
local key = KEYS[1]
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local count = tonumber(ARGV[4])
local ttl = tonumber(ARGV[5])

-- Remove entries outside the window
redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)

-- Count current entries
local current = redis.call('ZCARD', key)

-- Check if adding count would exceed limit
if current + count > limit then
    return 0
end

-- Add entries
for i = 1, count do
    redis.call('ZADD', key, now, now .. ':' .. i .. ':' .. math.random(1000000))
end

-- Set TTL
redis.call('PEXPIRE', key, ttl)

return 1
`

// Allow checks if one request for key is permitted.
func (r *RedisSlidingWindow) Allow(ctx context.Context, key string) error {
	return r.AllowN(ctx, key, 1)
}

// AllowN checks if n requests for key are permitted.
func (r *RedisSlidingWindow) AllowN(ctx context.Context, key string, n int) error {
	if n <= 0 {
		return nil
	}

	now := time.Now().UnixMicro()
	windowMicros := r.config.Interval.Microseconds()
	ttlMs := r.config.Interval.Milliseconds() * 2 // TTL = 2× window

	redisKey := r.keyPrefix + key

	result, err := r.client.Eval(ctx, slidingWindowScript,
		[]string{redisKey},
		now,
		windowMicros,
		r.config.Rate,
		n,
		ttlMs,
	)
	if err != nil {
		// On Redis failure, fail open (allow the request)
		// This prevents Redis outages from blocking all traffic
		return nil
	}

	// Parse result
	allowed := toInt(result)
	if allowed == 0 {
		return ErrRateLimited
	}
	return nil
}

// toInt converts Redis EVAL result to int.
func toInt(v any) int {
	switch val := v.(type) {
	case int64:
		return int(val)
	case int:
		return val
	case float64:
		return int(val)
	default:
		return 0
	}
}
