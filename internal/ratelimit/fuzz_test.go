package ratelimit_test

import (
	"context"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/internal/ratelimit"
)

func FuzzTokenBucket_Allow(f *testing.F) {
	f.Add("user:1", 10, 100, 20)
	f.Add("", 1, 1000, 1)
	f.Add("key", 100, 50, 100)

	f.Fuzz(func(t *testing.T, key string, rate int, intervalMs int, burst int) {
		if rate <= 0 || rate > 10000 {
			t.Skip()
		}
		if intervalMs <= 0 || intervalMs > 10000 {
			t.Skip()
		}
		if burst <= 0 || burst > 10000 {
			t.Skip()
		}

		tb := ratelimit.NewTokenBucket(ratelimit.Config{
			Rate:     rate,
			Interval: time.Duration(intervalMs) * time.Millisecond,
			Burst:    burst,
		})

		ctx := context.Background()
		for i := 0; i < burst+10; i++ {
			err := tb.Allow(ctx, key)
			if err != nil && !ratelimit.IsRateLimited(err) {
				t.Fatalf("unexpected error: %v", err)
			}
		}
	})
}

func FuzzTokenBucket_AllowN(f *testing.F) {
	f.Add("key", 5, 3)
	f.Add("", 10, 0)
	f.Add("x", 1, 100)

	f.Fuzz(func(t *testing.T, key string, burst int, n int) {
		if burst <= 0 || burst > 1000 {
			t.Skip()
		}
		if n < 0 || n > 1000 {
			t.Skip()
		}

		tb := ratelimit.NewTokenBucket(ratelimit.Config{
			Rate:  burst,
			Burst: burst,
		})

		ctx := context.Background()
		err := tb.AllowN(ctx, key, n)
		if err != nil && !ratelimit.IsRateLimited(err) {
			t.Fatalf("unexpected error: %v", err)
		}
	})
}
