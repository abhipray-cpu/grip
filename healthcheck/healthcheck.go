// Package healthcheck provides health monitoring for gRPC services using GRIP.
//
// The Checker tracks the health of multiple named components and provides
// an aggregate health status compatible with the gRPC Health Checking Protocol.
//
// Usage:
//
//	health := healthcheck.NewChecker()
//
//	// Register checks
//	health.Register("database", func(ctx context.Context) error {
//	    return db.Ping(ctx)
//	})
//	health.Register("cache", func(ctx context.Context) error {
//	    return redis.Ping(ctx).Err()
//	})
//
//	// Run all checks
//	results := health.RunChecks(ctx)
//	for name, status := range results {
//	    fmt.Printf("%s: %s\n", name, status)
//	}
//
//	// Overall health
//	if health.Overall() != healthcheck.StatusServing {
//	    log.Warn("service degraded")
//	}
//
//	// Manual status control
//	health.SetStatus("cache", healthcheck.StatusNotServing)
//
// Integration with GRIP pipelines:
//
//	u := unary.New(unary.WithHealthChecker(health))
package healthcheck

import ihc "github.com/abhipray-cpu/grip/internal/healthcheck"

// Status represents the health of a component.
//
//   - StatusServing: healthy and serving requests
//   - StatusNotServing: unhealthy, should not receive traffic
//   - StatusUnknown: health not yet determined
type Status = ihc.Status

const (
	StatusServing    = ihc.StatusServing
	StatusNotServing = ihc.StatusNotServing
	StatusUnknown    = ihc.StatusUnknown
)

// CheckFunc is a function that checks the health of a dependency.
type CheckFunc = ihc.CheckFunc

// Checker tracks the health of multiple components.
type Checker = ihc.Checker

// NewChecker creates a new health checker.
//
//	health := healthcheck.NewChecker()
//	health.Register("database", dbPingFunc)
//	health.Register("cache", cachePingFunc)
func NewChecker() *Checker {
	return ihc.NewChecker()
}
