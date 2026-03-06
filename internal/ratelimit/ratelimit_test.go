package ratelimit_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/abhipray-cpu/grip/internal/ratelimit"
)

// ============================
// Config Validation Tests
// ============================

func TestConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     ratelimit.Config
		wantErr bool
	}{
		{"valid basic", ratelimit.Config{Rate: 100}, false},
		{"valid with interval", ratelimit.Config{Rate: 100, Interval: time.Minute}, false},
		{"valid with burst", ratelimit.Config{Rate: 100, Burst: 200}, false},
		{"zero rate", ratelimit.Config{Rate: 0}, true},
		{"negative rate", ratelimit.Config{Rate: -1}, true},
		{"negative interval", ratelimit.Config{Rate: 100, Interval: -time.Second}, true},
		{"negative burst", ratelimit.Config{Rate: 100, Burst: -1}, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() err=%v, wantErr=%v", err, tt.wantErr)
			}
		})
	}
}

// ============================
// Token Bucket Tests
// ============================

func TestTokenBucket_AllowSingle(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:     2,
		Interval: time.Second,
		Burst:    2,
	})

	ctx := context.Background()

	// First 2 should succeed (burst capacity)
	if err := tb.Allow(ctx, "key1"); err != nil {
		t.Fatalf("first request should be allowed: %v", err)
	}
	if err := tb.Allow(ctx, "key1"); err != nil {
		t.Fatalf("second request should be allowed: %v", err)
	}

	// Third should be rejected
	if err := tb.Allow(ctx, "key1"); err == nil {
		t.Fatal("third request should be rate limited")
	} else if !ratelimit.IsRateLimited(err) {
		t.Fatalf("expected ErrRateLimited, got %v", err)
	}
}

func TestTokenBucket_PerKeyIsolation(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:  1,
		Burst: 1,
	})

	ctx := context.Background()

	// Exhaust key1
	if err := tb.Allow(ctx, "user:1"); err != nil {
		t.Fatal("key1 first should be allowed")
	}
	if err := tb.Allow(ctx, "user:1"); err == nil {
		t.Fatal("key1 second should be limited")
	}

	// key2 should still be allowed
	if err := tb.Allow(ctx, "user:2"); err != nil {
		t.Fatalf("key2 should be independent: %v", err)
	}
}

func TestTokenBucket_GlobalKey(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:  1,
		Burst: 1,
	})
	ctx := context.Background()

	if err := tb.Allow(ctx, ""); err != nil {
		t.Fatal("global key should be allowed")
	}
	if err := tb.Allow(ctx, ""); err == nil {
		t.Fatal("global key second should be limited")
	}
}

func TestTokenBucket_TokenReplenishment(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:     10,
		Interval: 100 * time.Millisecond,
		Burst:    1,
	})
	ctx := context.Background()

	// Use up the burst
	if err := tb.Allow(ctx, "key"); err != nil {
		t.Fatal("first should succeed")
	}
	if err := tb.Allow(ctx, "key"); err == nil {
		t.Fatal("should be limited after burst exhausted")
	}

	// Wait for replenishment
	time.Sleep(150 * time.Millisecond)

	if err := tb.Allow(ctx, "key"); err != nil {
		t.Fatalf("should be allowed after replenishment: %v", err)
	}
}

func TestTokenBucket_AllowN(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:  5,
		Burst: 5,
	})
	ctx := context.Background()

	if err := tb.AllowN(ctx, "key", 3); err != nil {
		t.Fatal("AllowN(3) should succeed with burst=5")
	}
	if err := tb.AllowN(ctx, "key", 3); err == nil {
		t.Fatal("AllowN(3) again should fail (only 2 tokens left)")
	}
	if err := tb.AllowN(ctx, "key", 2); err != nil {
		t.Fatal("AllowN(2) should succeed (2 tokens left)")
	}
}

func TestTokenBucket_AllowN_Zero(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{Rate: 1, Burst: 1})
	ctx := context.Background()

	if err := tb.AllowN(ctx, "key", 0); err != nil {
		t.Fatal("AllowN(0) should always succeed")
	}
	if err := tb.AllowN(ctx, "key", -1); err != nil {
		t.Fatal("AllowN(-1) should always succeed")
	}
}

func TestTokenBucket_ConcurrentAccess(t *testing.T) {
	const burst = 50
	const workers = 200

	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:  burst,
		Burst: burst,
	})
	ctx := context.Background()

	var allowed atomic.Int32
	var rejected atomic.Int32
	var wg sync.WaitGroup

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := tb.Allow(ctx, "shared")
			if err == nil {
				allowed.Add(1)
			} else {
				rejected.Add(1)
			}
		}()
	}

	wg.Wait()

	a := int(allowed.Load())
	r := int(rejected.Load())

	if a+r != workers {
		t.Fatalf("expected %d total, got %d allowed + %d rejected = %d", workers, a, r, a+r)
	}
	if a > burst {
		t.Fatalf("allowed %d exceeds burst %d", a, burst)
	}
	if a < 1 {
		t.Fatal("at least 1 should be allowed")
	}
}

func TestTokenBucket_Cleanup(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:  10,
		Burst: 10,
	})
	ctx := context.Background()

	// Create some buckets
	for i := 0; i < 5; i++ {
		_ = tb.Allow(ctx, string(rune('a'+i)))
	}

	if tb.Len() != 5 {
		t.Fatalf("expected 5 buckets, got %d", tb.Len())
	}

	// Cleanup with very small maxAge — all should be "stale"
	time.Sleep(10 * time.Millisecond)
	removed := tb.Cleanup(5 * time.Millisecond)
	if removed != 5 {
		t.Fatalf("expected 5 removed, got %d", removed)
	}
	if tb.Len() != 0 {
		t.Fatalf("expected 0 buckets after cleanup, got %d", tb.Len())
	}
}

func TestTokenBucket_Len(t *testing.T) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{Rate: 1, Burst: 1})
	if tb.Len() != 0 {
		t.Fatal("new bucket should have 0 entries")
	}
}

// ============================
// Redis Sliding Window Tests
// ============================

// mockRedis simulates a Redis EVAL for testing.
type mockRedis struct {
	mu      sync.Mutex
	entries map[string]int
	limits  map[string]int
}

func newMockRedis() *mockRedis {
	return &mockRedis{
		entries: make(map[string]int),
		limits:  make(map[string]int),
	}
}

func (m *mockRedis) Eval(_ context.Context, _ string, keys []string, args ...any) (any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	key := keys[0]
	limit := toInt(args[2])
	count := toInt(args[3])

	current := m.entries[key]
	if current+count > limit {
		return int64(0), nil // rejected
	}

	m.entries[key] += count
	m.limits[key] = limit
	return int64(1), nil // allowed
}

func toInt(v any) int {
	switch val := v.(type) {
	case int:
		return val
	case int64:
		return int(val)
	default:
		return 0
	}
}

func TestRedisSlidingWindow_AllowSingle(t *testing.T) {
	mock := newMockRedis()
	rsw := ratelimit.NewRedisSlidingWindow(mock, ratelimit.Config{
		Rate:     2,
		Interval: time.Second,
	})

	ctx := context.Background()

	if err := rsw.Allow(ctx, "key1"); err != nil {
		t.Fatalf("first request should be allowed: %v", err)
	}
	if err := rsw.Allow(ctx, "key1"); err != nil {
		t.Fatalf("second request should be allowed: %v", err)
	}
	if err := rsw.Allow(ctx, "key1"); err == nil {
		t.Fatal("third request should be rate limited")
	}
}

func TestRedisSlidingWindow_PerKey(t *testing.T) {
	mock := newMockRedis()
	rsw := ratelimit.NewRedisSlidingWindow(mock, ratelimit.Config{
		Rate:     1,
		Interval: time.Second,
	})
	ctx := context.Background()

	if err := rsw.Allow(ctx, "user:1"); err != nil {
		t.Fatal("user:1 should be allowed")
	}
	if err := rsw.Allow(ctx, "user:1"); err == nil {
		t.Fatal("user:1 second should be limited")
	}
	if err := rsw.Allow(ctx, "user:2"); err != nil {
		t.Fatal("user:2 should be allowed (independent)")
	}
}

func TestRedisSlidingWindow_AllowN(t *testing.T) {
	mock := newMockRedis()
	rsw := ratelimit.NewRedisSlidingWindow(mock, ratelimit.Config{
		Rate:     5,
		Interval: time.Second,
	})
	ctx := context.Background()

	if err := rsw.AllowN(ctx, "key", 3); err != nil {
		t.Fatal("AllowN(3) should succeed")
	}
	if err := rsw.AllowN(ctx, "key", 3); err == nil {
		t.Fatal("AllowN(3) again should fail")
	}
}

func TestRedisSlidingWindow_AllowN_Zero(t *testing.T) {
	mock := newMockRedis()
	rsw := ratelimit.NewRedisSlidingWindow(mock, ratelimit.Config{
		Rate:     1,
		Interval: time.Second,
	})
	ctx := context.Background()

	if err := rsw.AllowN(ctx, "key", 0); err != nil {
		t.Fatal("AllowN(0) should always succeed")
	}
}

func TestRedisSlidingWindow_WithKeyPrefix(t *testing.T) {
	mock := newMockRedis()
	rsw := ratelimit.NewRedisSlidingWindow(mock, ratelimit.Config{
		Rate:     1,
		Interval: time.Second,
	}, ratelimit.WithKeyPrefix("myapp:"))

	ctx := context.Background()
	_ = rsw.Allow(ctx, "key1")

	// Verify key prefix was applied
	mock.mu.Lock()
	_, exists := mock.entries["myapp:key1"]
	mock.mu.Unlock()

	if !exists {
		t.Fatal("expected key with prefix 'myapp:'")
	}
}

// ============================
// IsRateLimited Tests
// ============================

func TestIsRateLimited(t *testing.T) {
	if !ratelimit.IsRateLimited(ratelimit.ErrRateLimited) {
		t.Fatal("ErrRateLimited should be detected")
	}

	otherErr := context.DeadlineExceeded
	if ratelimit.IsRateLimited(otherErr) {
		t.Fatal("DeadlineExceeded should not be rate limited")
	}

	if ratelimit.IsRateLimited(nil) {
		t.Fatal("nil should not be rate limited")
	}
}

// ============================
// Benchmarks
// ============================

func BenchmarkTokenBucket_Allow(b *testing.B) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:  1000000,
		Burst: 1000000,
	})
	ctx := context.Background()

	b.ResetTimer()
	for b.Loop() {
		_ = tb.Allow(ctx, "bench")
	}
}

func BenchmarkTokenBucket_AllowParallel(b *testing.B) {
	tb := ratelimit.NewTokenBucket(ratelimit.Config{
		Rate:  1000000,
		Burst: 1000000,
	})
	ctx := context.Background()

	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = tb.Allow(ctx, "bench")
		}
	})
}
