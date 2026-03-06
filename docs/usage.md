# GRIP Usage Guide

> **Comprehensive API Reference and Code Examples**
>
> This guide covers all GRIP features with practical examples, best practices, and troubleshooting tips.

---

## Table of Contents

1. [Quick Start](#quick-start)
2. [Core Concepts](#core-concepts)
3. [Unary RPC](#unary-rpc)
4. [Streaming](#streaming)
5. [Resilience Patterns](#resilience-patterns)
6. [Observability](#observability)
7. [Error Handling](#error-handling)
8. [Advanced Patterns](#advanced-patterns)
9. [Migration Guide](#migration-guide)
10. [Best Practices](#best-practices)
11. [Troubleshooting](#troubleshooting)

---

## Quick Start

### Installation

```bash
go get github.com/abhipray-cpu/grip
```

### 30-Second Example

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/abhipray-cpu/grip/unary"
	"github.com/abhipray-cpu/grip/supervisor"
	"github.com/abhipray-cpu/grip/admission"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

func main() {
	// Create unary handler with admission control + retry
	u := unary.New(
		unary.WithAdmissionLimit(100), // Max 100 concurrent
		unary.WithSupervisorPolicy(&supervisor.SupervisorPolicy{
			Retry: &supervisor.RetryPolicy{
				MaxAttempts:    3,
				Backoff:        supervisor.ExponentialBackoff{InitialDuration: 100 * time.Millisecond},
				RetryableKinds: []core.FailureKind{core.FailureHandlerError},
			},
		}),
	)

	// Use as gRPC interceptor
	server := grpc.NewServer(
		grpc.UnaryInterceptor(u.UnaryServerInterceptor()),
	)

	// Your handler automatically gets:
	// ✅ Admission control (reject if too busy)
	// ✅ Panic recovery  
	// ✅ Graceful shutdown
	// ✅ Retry with exponential backoff
	// ✅ Metrics collection
}
```

---

## Core Concepts

### Failure Classification

GRIP classifies all execution outcomes into 9 distinct failure types:

```go
const (
	FailureSuccess               FailureKind = iota // Success (not a failure)
	FailureUserError                               // Client error (4xx)
	FailureHandlerError                            // Server error (5xx) 
	FailureHandlerTimeout                          // Handler exceeded deadline
	FailureContextCancelled                        // Client cancelled request
	FailureAdmissionRejected                       // Too busy, rejected
	FailureAdmissionSignaled                       // Queued with signal
	FailureStreamError                             // Stream closed unexpectedly
	FailurePanic                                   // Handler panicked
	FailureUnknown                                 // Unclassified error
)
```

### Execution Guarantees

Every execution provides guarantees about retry behavior and admission control:

```go
type ExecutionGuarantees struct {
	MaxRetries int           // Maximum retry attempts
	Backoff    time.Duration // Base backoff duration
}

type Execution struct {
	Context         context.Context      // Request context
	Guarantees      ExecutionGuarantees  // Retry guarantees
	AdmissionMode   AdmissionMode        // How to handle overload
	DeadlinePolicy  DeadlinePolicy       // When to apply timeouts
}
```

### Admission Modes

Control how GRIP handles capacity limits:

```go
const (
	AdmissionHardReject         AdmissionMode = iota // Reject immediately
	AdmissionSoftAllow                               // Allow but signal pressure  
	AdmissionSoftAllowWithSignal                     // Queue with backpressure signal
)
```

---

## Unary RPC

### Basic Usage

```go
package main

import (
	"context"
	"time"
	"github.com/abhipray-cpu/grip/unary"
	"github.com/abhipray-cpu/grip/core"
)

func businessLogicHandler(ctx context.Context, req *pb.Request) (*pb.Response, error) {
	// Your business logic here
	if req.Name == "" {
		return nil, status.Errorf(codes.InvalidArgument, "name required")
	}
	
	return &pb.Response{Message: "Hello " + req.Name}, nil
}

func main() {
	u := unary.New()
	
	server := grpc.NewServer(
		grpc.UnaryInterceptor(u.UnaryServerInterceptor()),
	)
	
	// Register your gRPC services
	pb.RegisterGreeterServer(server, &greeterService{})
}
```

### Admission Control

Protect your service from overload:

```go
import "github.com/abhipray-cpu/grip/admission"

// Limit to 50 concurrent requests
u := unary.New(
	unary.WithAdmissionLimit(50),
)

// Custom admission controller
ctrl := &admission.Controller{
	Limiter: admission.NewLimiter(100),  // 100 concurrent max
	Policy:  admission.HardReject,       // Reject when full
}

u := unary.New(unary.WithAdmissionController(ctrl))
```

### Retry Policies

Configure retry behavior:

```go
import "github.com/abhipray-cpu/grip/supervisor"

policy := &supervisor.SupervisorPolicy{
	Retry: &supervisor.RetryPolicy{
		MaxAttempts: 3,
		Backoff: supervisor.ExponentialBackoff{
			InitialDuration: 100 * time.Millisecond,
			MaxDuration:     5 * time.Second,
			Multiplier:      2.0,
		},
		RetryableKinds: []core.FailureKind{
			core.FailureHandlerError,     // 5xx errors
			core.FailureHandlerTimeout,   // Timeouts
		},
	},
	Restart: supervisor.RestartOnPanic,  // Restart on panic
}

u := unary.New(unary.WithSupervisorPolicy(policy))
```

### Graceful Shutdown

Handle shutdown signals:

```go
import (
	"github.com/abhipray-cpu/grip/lifecycle"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	shutdown := lifecycle.NewShutdown()
	
	u := unary.New(unary.WithShutdown(shutdown))
	
	server := grpc.NewServer(
		grpc.UnaryInterceptor(u.UnaryServerInterceptor()),
	)
	
	// Register shutdown hook for graceful stop
	shutdown.Register(func() {
		server.GracefulStop()
	})
	
	// Handle OS signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	
	go func() {
		<-sigCh
		shutdown.Shutdown("received signal")
	}()
	
	// Start server...
}
```

### Metrics Integration

#### Prometheus

```go
import (
	"github.com/abhipray-cpu/grip/prommetrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"net/http"
)

func main() {
	// Create Prometheus sink
	sink, err := prommetrics.NewSink(prommetrics.Options{
		Namespace: "myapp",
		Subsystem: "grpc",
	})
	if err != nil {
		log.Fatal(err)
	}
	
	// Register with default registry
	prometheus.MustRegister(sink)
	
	u := unary.New(unary.WithMetricsSink(sink))
	
	// Expose metrics endpoint
	http.Handle("/metrics", promhttp.Handler())
	go http.ListenAndServe(":9090", nil)
	
	// Rest of server setup...
}
```

#### OpenTelemetry

```go
import (
	"github.com/abhipray-cpu/grip/otelmetrics"
	"go.opentelemetry.io/otel/metric/global"
)

func main() {
	// Create OTel sink
	sink, err := otelmetrics.NewSink(otelmetrics.Options{
		MeterProvider: global.MeterProvider(),
	})
	if err != nil {
		log.Fatal(err)
	}
	
	u := unary.New(unary.WithMetricsSink(sink))
}
```

---

## Streaming

### Server Streaming

```go
import "github.com/abhipray-cpu/grip/serverstream"

func (s *server) ListItems(req *pb.ListRequest, stream pb.Service_ListItemsServer) error {
	// Create stream engine
	engine := serverstream.NewEngine(
		serverstream.WithAdmissionLimit(20),
		serverstream.WithShutdown(s.shutdown),
	)
	
	// Your streaming handler
	handler := func(ctx context.Context, stream grpc.ServerStream) error {
		for i := 0; i < 100; i++ {
			if err := ctx.Err(); err != nil {
				return err  // Respect client cancellation
			}
			
			item := &pb.Item{Id: int64(i), Name: fmt.Sprintf("item-%d", i)}
			if err := stream.SendMsg(item); err != nil {
				return err
			}
			
			time.Sleep(10 * time.Millisecond)  // Simulate work
		}
		return nil
	}
	
	return engine.Run(stream.Context(), stream, handler)
}

// Use as interceptor (recommended)
func main() {
	interceptor := serverstream.StreamServerInterceptor(
		serverstream.WithAdmissionLimit(50),
	)
	
	server := grpc.NewServer(
		grpc.StreamInterceptor(interceptor),
	)
}
```

### Client Streaming

```go
import "github.com/abhipray-cpu/grip/clientstream"

func (s *server) UploadData(stream pb.Service_UploadDataServer) error {
	opts := clientstream.Options{
		OrderingMode:      clientstream.OrderingModeKeyedFIFO,  // Per-key ordering
		BackpressurePolicy: clientstream.BackpressurePolicyQueue,  // Queue messages
		AdmissionLimit:    10,  // Max 10 concurrent messages
	}
	
	handler := func(ctx context.Context, msg *pb.DataChunk) error {
		// Process each chunk
		log.Printf("Processing chunk %d, size: %d", msg.SequenceId, len(msg.Data))
		
		// Your processing logic here
		return s.storage.Store(ctx, msg)
	}
	
	interceptor := clientstream.New(opts)
	return interceptor.Handle(stream, handler)
}
```

### Bidirectional Streaming

```go
import "github.com/abhipray-cpu/grip/bidistream"

func (s *server) Chat(stream pb.Service_ChatServer) error {
	// Configure bidirectional stream
	interceptor := bidistream.New[*pb.ChatMessage, *pb.ChatResponse](
		bidistream.WithBackpressure(&backpressure.Controller{
			Policy:  backpressure.DropOldest,
			Limiter: backpressure.NewLimiter(5),  // Max 5 pending
			Queue:   backpressure.NewQueue(20),   // 20 message buffer
		}),
		bidistream.WithOrdering(bidistream.KeyedFIFO),
	)
	
	handler := func(ctx context.Context, msg *pb.ChatMessage) (*pb.ChatResponse, error) {
		log.Printf("Chat from %s: %s", msg.UserId, msg.Content)
		
		// Echo response
		return &pb.ChatResponse{
			MessageId: msg.MessageId,
			Echo:      "Received: " + msg.Content,
		}, nil
	}
	
	return interceptor.Handle(stream, handler)
}
```

#### Ordering Modes

Control message processing order:

```go
// No ordering - maximum throughput
opts := clientstream.Options{
	OrderingMode: clientstream.OrderingModeNone,
}

// Global FIFO - all messages in order
opts := clientstream.Options{
	OrderingMode: clientstream.OrderingModeFIFO,
}

// Per-key FIFO - messages with same key in order
opts := clientstream.Options{
	OrderingMode: clientstream.OrderingModeKeyedFIFO,
}

// Custom ordering resolver
resolver := func(msg Message) string {
	return msg.Headers["user-id"]  // Order by user ID
}

bidi := bidistream.New(
	bidistream.WithKeyedOrdering(resolver),
)
```

---

## Resilience Patterns

### Rate Limiting

#### In-Memory Token Bucket

```go
import "github.com/abhipray-cpu/grip/ratelimit"

// Per-key rate limiting
limiter := ratelimit.NewTokenBucket(ratelimit.Config{
	Rate:     100,                    // 100 requests
	Interval: time.Second,           // per second  
	Burst:    20,                    // burst up to 20
})

// Check rate limit
ctx := context.Background()
key := "user:123"

if err := limiter.Allow(ctx, key); err != nil {
	// Rate limited - reject request
	return status.Errorf(codes.ResourceExhausted, "rate limited")
}

// Allow N tokens
if err := limiter.AllowN(ctx, key, 5); err != nil {
	return status.Errorf(codes.ResourceExhausted, "insufficient quota")
}

// Cleanup stale buckets (call periodically)
cleaned := limiter.Cleanup(time.Hour)  // Remove buckets older than 1h
log.Printf("Cleaned %d stale buckets", cleaned)
```

#### Distributed Redis Rate Limiting

```go
import (
	"github.com/abhipray-cpu/grip/ratelimit"
	"github.com/go-redis/redis/v8"
)

// Redis adapter
type redisAdapter struct {
	client *redis.Client
}

func (r *redisAdapter) Eval(ctx context.Context, script string, keys []string, args ...interface{}) (interface{}, error) {
	return r.client.Eval(ctx, script, keys, args...).Result()
}

func main() {
	rdb := redis.NewClient(&redis.Options{
		Addr: "localhost:6379",
	})
	
	limiter := ratelimit.NewRedisSlidingWindow(
		&redisAdapter{client: rdb},
		ratelimit.Config{
			Rate:     1000,              // 1000 requests  
			Interval: time.Minute,       // per minute
			Burst:    100,               // burst to 100
		},
	)
	
	// Use same API as token bucket
	if err := limiter.Allow(ctx, "api_key:abc123"); err != nil {
		// Handle rate limit...
	}
}
```

### Circuit Breaker

```go
import "github.com/abhipray-cpu/grip/circuitbreaker"

func main() {
	breaker := circuitbreaker.New(circuitbreaker.Config{
		FailureThreshold:      5,               // Open after 5 failures
		SuccessThreshold:      2,               // Close after 2 successes  
		Timeout:              30 * time.Second, // Try again after 30s
		HalfOpenMaxRequests:  1,               // Allow 1 probe request
		OnStateChange: func(from, to circuitbreaker.State) {
			log.Printf("Circuit breaker: %s -> %s", from, to)
		},
	})
	
	// Protect a service call
	if err := breaker.Allow(); err != nil {
		return status.Errorf(codes.Unavailable, "circuit open: %v", err)
	}
	
	// Make the call
	result, err := externalService.Call(ctx, req)
	
	// Record outcome
	if err != nil {
		breaker.RecordFailure()
		return err
	}
	
	breaker.RecordSuccess()
	return result
}
```

### Load Shedding

```go
import "github.com/abhipray-cpu/grip/loadshed"

func main() {
	shedder := loadshed.New(loadshed.Config{
		MaxConcurrency: 100,
		Thresholds: map[loadshed.Priority]float64{
			loadshed.Critical:   1.0,   // Always admit critical
			loadshed.High:       0.8,   // Admit high up to 80%
			loadshed.Normal:     0.6,   // Admit normal up to 60%  
			loadshed.Low:        0.4,   // Admit low up to 40%
			loadshed.BestEffort: 0.1,   // Admit best-effort up to 10%
		},
		OnShed: func(priority loadshed.Priority, utilization float64) {
			log.Printf("Load shedding %s requests at %.1f%% utilization", 
				priority, utilization*100)
		},
	})
	
	// Extract priority from context
	priority := loadshed.Normal  // Default
	if p, ok := loadshed.PriorityFromContext(ctx); ok {
		priority = p
	}
	
	// Try to admit
	if err := shedder.Admit(ctx, priority); err != nil {
		return status.Errorf(codes.ResourceExhausted, "load shed: %v", err)
	}
	defer shedder.Release()  // Always release
	
	// Process request...
}

// Set priority in client context
func clientCall() {
	ctx := loadshed.WithPriority(context.Background(), loadshed.High)
	// Make gRPC call with high priority context
}
```

### Dynamic Configuration

```go
import "github.com/abhipray-cpu/grip/dynconfig"

func main() {
	// Create dynamic values
	maxRetries := dynconfig.New(3)  // Default: 3 retries
	timeout := dynconfig.New(30 * time.Second)
	
	// Listen for changes
	maxRetries.OnChange(func(oldVal, newVal int) {
		log.Printf("Max retries changed: %d -> %d", oldVal, newVal)
	})
	
	// Use in hot path (very fast: ~1.8ns)
	retries := maxRetries.Get()
	deadline := timeout.Get()
	
	// Update from config reload (thread-safe)
	go func() {
		for range configReloadCh {
			cfg := loadConfig()
			maxRetries.Set(cfg.MaxRetries)
			timeout.Set(cfg.Timeout)
		}
	}()
	
	// Debug current values
	snapshot := dynconfig.Snapshot()
	log.Printf("Config snapshot: %+v", snapshot)
}
```

### Health Checks

```go
import "github.com/abhipray-cpu/grip/healthcheck"

func main() {
	checker := healthcheck.New()
	
	// Register component health checks
	checker.Register("database", func(ctx context.Context) error {
		return db.Ping(ctx)
	})
	
	checker.Register("redis", func(ctx context.Context) error {
		return rdb.Ping(ctx).Err()
	})
	
	checker.Register("external_api", func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err := apiClient.Health(ctx)
		return err
	})
	
	// Check specific component
	if err := checker.RunCheck(ctx, "database"); err != nil {
		log.Printf("Database unhealthy: %v", err)
	}
	
	// Overall health status
	status := checker.Overall(ctx)
	switch status {
	case healthcheck.StatusServing:
		log.Println("All systems healthy")
	case healthcheck.StatusNotServing:
		log.Println("Some systems unhealthy")
	case healthcheck.StatusUnknown:
		log.Println("Health status unknown")
	}
	
	// HTTP endpoint for load balancers
	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		status := checker.Overall(r.Context())
		if status == healthcheck.StatusServing {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		fmt.Fprintf(w, "Status: %s", status)
	})
}
```

---

## Observability

### Tracing

```go
import "github.com/abhipray-cpu/grip/tracing"

func main() {
	// Create tracer (use NoopTracer for zero overhead)
	tracer := tracing.NewTracer("my-service")
	
	u := unary.New(unary.WithTracing(tracer))
	
	// Manual tracing in handlers
	handler := func(ctx context.Context, req *pb.Request) (*pb.Response, error) {
		span := tracer.StartSpan(ctx, "business-logic")
		defer span.End()
		
		// Add attributes
		span.SetAttribute("user.id", req.UserId)
		span.SetAttribute("request.size", len(req.Data))
		
		// Record events
		span.RecordEvent("processing started")
		
		result, err := processRequest(req)
		if err != nil {
			span.RecordEvent("processing failed", tracing.WithError(err))
			return nil, err
		}
		
		span.RecordEvent("processing completed")
		return result, nil
	}
}
```

### Custom Metrics

```go
import "github.com/abhipray-cpu/grip/metrics"

// Implement custom metrics sink
type customSink struct {
	requestCounter prometheus.Counter
}

func (s *customSink) OnStart(ctx context.Context) {
	s.requestCounter.Inc()
}

func (s *customSink) OnSuccess(ctx context.Context) {
	// Track success metrics
}

func (s *customSink) OnFailure(ctx context.Context, kind core.FailureKind) {
	// Track failure metrics by type
}

func (s *customSink) OnRetry(ctx context.Context, attempt int) {
	// Track retry metrics
}

func (s *customSink) OnGiveUp(ctx context.Context, kind core.FailureKind) {
	// Track final failure metrics
}

// Use custom sink
u := unary.New(unary.WithMetricsSink(&customSink{
	requestCounter: prometheus.NewCounter(prometheus.CounterOpts{
		Name: "grpc_requests_total",
	}),
}))
```

---

## Error Handling

### Error Classification

GRIP automatically classifies all errors for consistent handling:

```go
import "github.com/abhipray-cpu/grip/internal/errors"

func classifyError(err error) core.FailureKind {
	// GRIP's error classifier handles:
	
	switch {
	case err == nil:
		return core.FailureSuccess
		
	case errors.Is(err, context.Canceled):
		return core.FailureContextCancelled
		
	case errors.Is(err, context.DeadlineExceeded):
		return core.FailureHandlerTimeout
		
	case isUserError(err):  // 4xx gRPC codes
		return core.FailureUserError
		
	case isAdmissionError(err):
		return core.FailureAdmissionRejected
		
	default:
		return core.FailureHandlerError  // 5xx
	}
}
```

### gRPC Code Mapping

GRIP maps failure kinds to appropriate gRPC status codes:

| Failure Kind | gRPC Code | HTTP Equivalent |
|-------------|-----------|-----------------|
| `FailureSuccess` | `OK` | 200 OK |
| `FailureUserError` | `InvalidArgument` | 400 Bad Request |
| `FailureHandlerError` | `Unknown` | 500 Internal Server Error |
| `FailureHandlerTimeout` | `DeadlineExceeded` | 504 Gateway Timeout |
| `FailureContextCancelled` | `Canceled` | 499 Client Closed Request |
| `FailureAdmissionRejected` | `ResourceExhausted` | 503 Service Unavailable |
| `FailureStreamError` | `Unavailable` | 503 Service Unavailable |
| `FailurePanic` | `Unknown` | 500 Internal Server Error |

### Custom Error Wrapping

```go
import "github.com/abhipray-cpu/grip/core"

// Create user errors that won't be retried
func validateRequest(req *pb.Request) error {
	if req.Email == "" {
		return core.UserError(codes.InvalidArgument, "email required")
	}
	
	if !isValidEmail(req.Email) {
		return core.UserErrorf(codes.InvalidArgument, "invalid email: %s", req.Email)
	}
	
	return nil
}

// Wrap infrastructure errors for retry
func callExternalAPI(ctx context.Context) error {
	resp, err := http.Get("https://api.example.com/data")
	if err != nil {
		// Network errors should be retried
		return core.HandlerError(codes.Unavailable, "external API unavailable", err)
	}
	
	if resp.StatusCode >= 500 {
		// Server errors should be retried
		return core.HandlerErrorf(codes.Internal, "external API error: %d", resp.StatusCode)
	}
	
	if resp.StatusCode >= 400 {
		// Client errors should not be retried
		return core.UserErrorf(codes.InvalidArgument, "invalid request: %d", resp.StatusCode)
	}
	
	return nil
}
```

---

## Advanced Patterns

### Per-Key Ordering with Custom Key Extraction

```go
// Custom key extraction for bidirectional stream
keyExtractor := func(msg *pb.Message) string {
	// Combine user ID and room ID for chat ordering
	return fmt.Sprintf("user:%s:room:%s", msg.UserId, msg.RoomId)
}

bidi := bidistream.New(
	bidistream.WithKeyedOrdering(keyExtractor),
)
```

### Deadline Policies

Control when deadlines are applied:

```go
exec := core.Execution{
	Context:        ctx,
	DeadlinePolicy: core.DeadlineBeforeAdmission,  // Apply deadline before admission check
	AdmissionMode:  core.AdmissionHardReject,
	Guarantees: core.ExecutionGuarantees{
		MaxRetries: 3,
		Backoff:    100 * time.Millisecond,
	},
}

// DeadlineAfterAdmission - Apply deadline after admission (default)
// DeadlineIgnore - Don't modify context deadline
```

### Supervisor Hooks

Get notified about execution lifecycle:

```go
hooks := supervisor.Hooks{
	OnStart: func(ctx context.Context) {
		log.Printf("Execution started: %s", getRequestID(ctx))
	},
	
	OnSuccess: func(ctx context.Context) {
		metrics.IncrementSuccess(getEndpoint(ctx))
	},
	
	OnFailure: func(ctx context.Context, kind core.FailureKind) {
		log.Printf("Execution failed: %s, kind: %s", getRequestID(ctx), kind)
		
		if kind == core.FailurePanic {
			alerting.SendAlert("Service panic", getRequestID(ctx))
		}
	},
	
	OnRetry: func(ctx context.Context, attempt int) {
		log.Printf("Retry attempt %d for request %s", attempt, getRequestID(ctx))
		metrics.IncrementRetry(getEndpoint(ctx), attempt)
	},
	
	OnGiveUp: func(ctx context.Context, kind core.FailureKind) {
		log.Printf("Giving up on request %s after %s", getRequestID(ctx), kind)
		metrics.IncrementGiveUp(getEndpoint(ctx), kind.String())
	},
}

u := unary.New(unary.WithHooks(hooks))
```

### Combining Multiple Patterns

```go
func createResilientService() *grpc.Server {
	// Rate limiter with Redis backend
	redisClient := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
	rateLimiter := ratelimit.NewRedisSlidingWindow(
		&redisAdapter{client: redisClient},
		ratelimit.Config{Rate: 1000, Interval: time.Minute, Burst: 100},
	)
	
	// Circuit breaker
	breaker := circuitbreaker.New(circuitbreaker.Config{
		FailureThreshold: 5,
		Timeout:         30 * time.Second,
		OnStateChange: func(from, to circuitbreaker.State) {
			log.Printf("Circuit breaker state: %s -> %s", from, to)
		},
	})
	
	// Load shedder
	shedder := loadshed.New(loadshed.Config{
		MaxConcurrency: 200,
		Thresholds: map[loadshed.Priority]float64{
			loadshed.Critical: 1.0,
			loadshed.High:     0.8,
			loadshed.Normal:   0.6,
			loadshed.Low:      0.4,
		},
	})
	
	// Health checker
	health := healthcheck.New()
	health.Register("database", func(ctx context.Context) error {
		return db.Ping(ctx)
	})
	
	// Metrics
	promSink, _ := prommetrics.NewSink(prommetrics.Options{
		Namespace: "myapp",
		Subsystem: "grpc",
	})
	
	// Shutdown coordinator
	shutdown := lifecycle.NewShutdown()
	
	// Custom interceptor that combines everything
	unaryInterceptor := func(
		ctx context.Context,
		req interface{},
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		// Extract priority
		priority := loadshed.PriorityFromContext(ctx)
		
		// Check health
		if health.Overall(ctx) != healthcheck.StatusServing {
			return nil, status.Errorf(codes.Unavailable, "service unhealthy")
		}
		
		// Check circuit breaker
		if err := breaker.Allow(); err != nil {
			return nil, status.Errorf(codes.Unavailable, "circuit open")
		}
		
		// Check rate limits
		userID := getUserID(ctx)
		if err := rateLimiter.Allow(ctx, userID); err != nil {
			breaker.RecordFailure()
			return nil, status.Errorf(codes.ResourceExhausted, "rate limited")
		}
		
		// Check load shedding
		if err := shedder.Admit(ctx, priority); err != nil {
			breaker.RecordFailure()
			return nil, status.Errorf(codes.ResourceExhausted, "load shed")
		}
		defer shedder.Release()
		
		// Execute with GRIP
		u := unary.New(
			unary.WithMetricsSink(promSink),
			unary.WithShutdown(shutdown),
			unary.WithAdmissionLimit(50),
			unary.WithSupervisorPolicy(&supervisor.SupervisorPolicy{
				Retry: &supervisor.RetryPolicy{
					MaxAttempts:    3,
					Backoff:        supervisor.ExponentialBackoff{InitialDuration: 100 * time.Millisecond},
					RetryableKinds: []core.FailureKind{core.FailureHandlerError},
				},
			}),
		)
		
		resp, err := u.Execute(ctx, func(execCtx context.Context) (interface{}, error) {
			return handler(execCtx, req)
		})
		
		// Record circuit breaker outcome
		if err != nil {
			breaker.RecordFailure()
		} else {
			breaker.RecordSuccess()
		}
		
		return resp, err
	}
	
	return grpc.NewServer(
		grpc.UnaryInterceptor(unaryInterceptor),
	)
}
```

---

## Migration Guide

### From Basic gRPC

**Before (basic gRPC):**
```go
server := grpc.NewServer()
pb.RegisterGreeterServer(server, &greeterService{})
```

**After (with GRIP):**
```go
u := unary.New(
	unary.WithAdmissionLimit(100),    // Prevent overload
	unary.WithSupervisorPolicy(&supervisor.SupervisorPolicy{
		Retry: &supervisor.RetryPolicy{
			MaxAttempts: 3,
			Backoff:     supervisor.ExponentialBackoff{InitialDuration: 100 * time.Millisecond},
		},
	}),
)

server := grpc.NewServer(
	grpc.UnaryInterceptor(u.UnaryServerInterceptor()),
)
pb.RegisterGreeterServer(server, &greeterService{})
```

### From go-grpc-middleware

**Before:**
```go
server := grpc.NewServer(
	grpc.ChainUnaryInterceptor(
		grpc_recovery.UnaryServerInterceptor(),
		grpc_prometheus.UnaryServerInterceptor,
		grpc_retry.UnaryServerInterceptor(),
	),
)
```

**After:**
```go
// GRIP provides all of this plus more in a single, optimized interceptor
u := unary.New(
	unary.WithAdmissionLimit(100),    // Better than just recovery
	unary.WithMetricsSink(promSink),  // Better than basic Prometheus
	unary.WithSupervisorPolicy(retryPolicy),  // Better than basic retry
)

server := grpc.NewServer(
	grpc.UnaryInterceptor(u.UnaryServerInterceptor()),
)
```

### Incremental Adoption

You can adopt GRIP incrementally:

```go
// Phase 1: Add basic GRIP with minimal configuration
u := unary.New()
server := grpc.NewServer(
	grpc.ChainUnaryInterceptor(
		existingInterceptor1,
		u.UnaryServerInterceptor(),  // Add GRIP
		existingInterceptor2,
	),
)

// Phase 2: Add admission control
u := unary.New(unary.WithAdmissionLimit(100))

// Phase 3: Add retry logic
u := unary.New(
	unary.WithAdmissionLimit(100),
	unary.WithSupervisorPolicy(retryPolicy),
)

// Phase 4: Add metrics
u := unary.New(
	unary.WithAdmissionLimit(100),
	unary.WithSupervisorPolicy(retryPolicy),
	unary.WithMetricsSink(promSink),
)

// Phase 5: Replace other interceptors
server := grpc.NewServer(
	grpc.UnaryInterceptor(u.UnaryServerInterceptor()),  // GRIP only
)
```

---

## Best Practices

### 1. Always Use Contexts with Timeouts

```go
// ❌ Bad: No timeout
ctx := context.Background()

// ✅ Good: Always set reasonable timeouts
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
```

### 2. Configure Admission Limits Based on Capacity

```go
// ❌ Bad: No admission control
u := unary.New()

// ✅ Good: Limit based on your service's capacity
u := unary.New(
	unary.WithAdmissionLimit(100),  // Tested service capacity
)

// ✅ Better: Dynamic limits based on resources
cpus := runtime.NumCPU()
limit := cpus * 25  // 25 requests per CPU
u := unary.New(unary.WithAdmissionLimit(limit))
```

### 3. Retry Only Transient Errors

```go
retryPolicy := &supervisor.RetryPolicy{
	MaxAttempts: 3,
	RetryableKinds: []core.FailureKind{
		core.FailureHandlerError,    // 5xx errors - retry
		core.FailureHandlerTimeout,  // Timeouts - retry
		// Don't retry user errors or cancellations
	},
}
```

### 4. Use Exponential Backoff with Jitter

```go
backoff := supervisor.ExponentialBackoff{
	InitialDuration: 100 * time.Millisecond,
	MaxDuration:     5 * time.Second,
	Multiplier:      2.0,
	Jitter:          true,  // Avoid thundering herd
}
```

### 5. Monitor Circuit Breaker State Changes

```go
breaker := circuitbreaker.New(circuitbreaker.Config{
	OnStateChange: func(from, to circuitbreaker.State) {
		if to == circuitbreaker.StateOpen {
			// Alert when circuit opens
			alerting.SendAlert("Circuit breaker opened", service)
		}
		metrics.RecordCircuitState(service, to.String())
	},
})
```

### 6. Set Appropriate Rate Limits

```go
// ❌ Bad: Same rate limit for all users
limiter := ratelimit.NewTokenBucket(ratelimit.Config{Rate: 100, Interval: time.Second})

// ✅ Good: Different limits per user tier
func getRateLimit(userTier string) ratelimit.Config {
	switch userTier {
	case "premium":
		return ratelimit.Config{Rate: 1000, Interval: time.Second, Burst: 100}
	case "standard": 
		return ratelimit.Config{Rate: 100, Interval: time.Second, Burst: 10}
	default:
		return ratelimit.Config{Rate: 10, Interval: time.Second, Burst: 1}
	}
}
```

### 7. Use Graceful Shutdown

```go
func main() {
	shutdown := lifecycle.NewShutdown()
	
	// Register cleanup functions
	shutdown.Register(func() {
		log.Println("Closing database connections")
		db.Close()
	})
	
	shutdown.Register(func() {
		log.Println("Stopping background workers")
		workers.Stop()
	})
	
	// Handle signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	
	go func() {
		<-sigCh
		log.Println("Shutting down gracefully...")
		shutdown.Shutdown("signal received")
	}()
}
```

### 8. Implement Health Checks

```go
health := healthcheck.New()

// Check critical dependencies
health.Register("database", func(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return db.Ping(ctx)
})

// Don't check non-critical dependencies in health endpoint
health.Register("cache", func(ctx context.Context) error {
	// Cache failures shouldn't mark service unhealthy
	return nil  // Always healthy
})
```

---

## Troubleshooting

### Common Issues

#### 1. High Request Latency

**Symptoms:** Requests taking longer than expected

**Diagnosis:**
```go
// Check admission queue
ctrl := admission.NewController(admission.NewLimiter(50))
queueLen := ctrl.QueueLength()  // High queue = admission bottleneck

// Check retry attempts
hooks := supervisor.Hooks{
	OnRetry: func(ctx context.Context, attempt int) {
		log.Printf("Retry %d for request %s", attempt, getRequestID(ctx))
	},
}
```

**Solutions:**
- Increase admission limit if service can handle more load
- Reduce retry attempts or backoff duration
- Check ordering policies - FIFO ordering adds latency
- Profile handlers for bottlenecks

#### 2. Resource Exhausted Errors

**Symptoms:** `codes.ResourceExhausted` errors

**Diagnosis:**
```go
// Check what's causing resource exhaustion
hooks := supervisor.Hooks{
	OnFailure: func(ctx context.Context, kind core.FailureKind) {
		if kind == core.FailureAdmissionRejected {
			log.Printf("Admission rejected for %s", getRequestID(ctx))
			metrics.IncrementAdmissionRejections()
		}
	},
}
```

**Solutions:**
- Increase admission limit
- Implement load shedding with priority levels
- Add backpressure queue
- Scale horizontally

#### 3. Circuit Breaker Stuck Open

**Symptoms:** All requests failing with `ErrCircuitOpen`

**Diagnosis:**
```go
state := breaker.State()
failures, successes := breaker.Counters()
log.Printf("Circuit state: %s, failures: %d, successes: %d", state, failures, successes)
```

**Solutions:**
```go
// Reset circuit breaker manually
breaker.Reset()

// Or adjust thresholds
config := circuitbreaker.Config{
	FailureThreshold: 10,        // Increase threshold
	SuccessThreshold: 1,         // Decrease success requirement
	Timeout:         10 * time.Second,  // Shorter timeout
}
```

#### 4. Memory Leaks in Rate Limiter

**Symptoms:** Growing memory usage over time

**Diagnosis:**
```go
bucketCount := tokenBucket.Len()  // Growing bucket count
log.Printf("Active buckets: %d", bucketCount)
```

**Solutions:**
```go
// Cleanup stale buckets periodically
ticker := time.NewTicker(time.Hour)
go func() {
	for range ticker.C {
		cleaned := tokenBucket.Cleanup(24 * time.Hour)
		log.Printf("Cleaned %d stale buckets", cleaned)
	}
}()
```

#### 5. Deadlocks in Ordered Streams

**Symptoms:** Stream processing stops

**Diagnosis:**
- Check if keys are balanced
- Monitor ordering queue lengths
- Look for circular dependencies

**Solutions:**
```go
// Use shorter keys to reduce contention
keyExtractor := func(msg *pb.Message) string {
	// ❌ Bad: Too specific, creates many queues
	return fmt.Sprintf("user:%s:session:%s:action:%s", 
		msg.UserId, msg.SessionId, msg.Action)
	
	// ✅ Good: Balanced partitioning  
	return fmt.Sprintf("shard:%d", hash(msg.UserId)%16)
}
```

### Debugging Tools

#### 1. Enable Detailed Logging

```go
import "log/slog"

logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
	Level: slog.LevelDebug,
}))

hooks := supervisor.Hooks{
	OnStart: func(ctx context.Context) {
		logger.Debug("execution started", "request_id", getRequestID(ctx))
	},
	OnRetry: func(ctx context.Context, attempt int) {
		logger.Warn("retrying request", 
			"request_id", getRequestID(ctx),
			"attempt", attempt)
	},
}
```

#### 2. Export Metrics

```go
// Custom debug metrics
var (
	admissionGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "grip_admission_capacity_used",
	})
	
	circuitStateGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "grip_circuit_breaker_state",
	})
)

// Update periodically
go func() {
	for range time.Tick(time.Second) {
		admissionGauge.Set(float64(admission.InFlight()))
		circuitStateGauge.Set(float64(breaker.State()))
	}
}()
```

#### 3. Health Check Endpoints

```go
// Debug endpoint
http.HandleFunc("/debug/grip", func(w http.ResponseWriter, r *http.Request) {
	status := struct {
		Admission struct {
			Limit    int `json:"limit"`
			InFlight int `json:"in_flight"`
			Queue    int `json:"queue_length"`
		} `json:"admission"`
		CircuitBreaker struct {
			State    string `json:"state"`
			Failures int    `json:"failures"`
		} `json:"circuit_breaker"`
		RateLimit struct {
			Buckets int `json:"active_buckets"`
		} `json:"rate_limit"`
	}{}
	
	// Fill status...
	json.NewEncoder(w).Encode(status)
})
```

### Performance Tuning

#### 1. Optimize Hot Paths

```go
// Use noop implementations for maximum performance
u := unary.New(
	unary.WithMetricsSink(metrics.NoopSink{}),  // Zero overhead
	unary.WithTracing(tracing.NoopTracer{}),    // Zero overhead
)

// Or conditional tracing
var tracer tracing.Tracer
if os.Getenv("ENABLE_TRACING") == "true" {
	tracer = tracing.NewTracer("service")
} else {
	tracer = tracing.NoopTracer{}
}
```

#### 2. Tune Admission Limits

```go
// Start conservative, measure, then increase
admissionLimit := 50

// Monitor queue length and latency
if avgQueueLength < 5 && p95Latency < threshold {
	admissionLimit *= 1.2  // Increase by 20%
}
```

#### 3. Optimize Ordering

```go
// No ordering = maximum throughput
opts := clientstream.Options{
	OrderingMode: clientstream.OrderingModeNone,
}

// Global FIFO = maximum consistency, lower throughput
opts := clientstream.Options{
	OrderingMode: clientstream.OrderingModeFIFO,
}

// Per-key FIFO = balance of both
opts := clientstream.Options{
	OrderingMode: clientstream.OrderingModeKeyedFIFO,
}
```

---

*Last updated: 10 February 2025 | GRIP v0.1.0*