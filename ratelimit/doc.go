// Package ratelimit provides rate limiting for gRPC services.
//
// Two implementations are available:
//   - Token bucket (in-memory): per-key rate limiting with burst support
//   - Redis sliding window (distributed): cross-instance rate limiting
//
// The Redis implementation uses a RedisClient interface, allowing any
// Redis client library (go-redis, redigo, etc.) to be used.
//
// Example:
//
//	limiter := ratelimit.NewTokenBucket(ratelimit.TokenBucketConfig{
//	    Rate:      100,
//	    BurstSize: 10,
//	})
//	if err := limiter.Allow(ctx, key); err != nil {
//	    return status.Error(codes.ResourceExhausted, "rate limited")
//	}
package ratelimit
