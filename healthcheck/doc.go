// Package healthcheck provides component-level health monitoring.
//
// Health checks report the status of individual components (database,
// cache, external APIs) and aggregate them into an overall service health.
//
// Example:
//
//	checker := healthcheck.New()
//	checker.Register("database", dbHealthFunc)
//	checker.Register("cache", cacheHealthFunc)
//	status := checker.Check(ctx)
package healthcheck
