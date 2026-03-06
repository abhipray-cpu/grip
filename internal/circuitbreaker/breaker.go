package circuitbreaker

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ============================
// Circuit Breaker States
// ============================

// State represents the circuit breaker state.
type State int32

const (
	// StateClosed is the normal operating state. Requests flow through.
	StateClosed State = iota

	// StateOpen means the circuit is tripped. Requests are rejected immediately.
	StateOpen

	// StateHalfOpen means the circuit is testing. A limited number of
	// requests are allowed through to probe recovery.
	StateHalfOpen
)

// String returns the string representation of a state.
func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateOpen:
		return "open"
	case StateHalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// ============================
// Errors
// ============================

// ErrCircuitOpen indicates the circuit breaker is open and rejecting requests.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// IsCircuitOpen checks whether err is a circuit breaker rejection.
func IsCircuitOpen(err error) bool {
	return errors.Is(err, ErrCircuitOpen)
}

// ============================
// Configuration
// ============================

// Config defines the circuit breaker parameters.
type Config struct {
	// FailureThreshold is the number of consecutive failures to trip the circuit.
	// Default: 5
	FailureThreshold int

	// SuccessThreshold is the number of consecutive successes in half-open
	// to close the circuit. Default: 2
	SuccessThreshold int

	// Timeout is how long the circuit stays open before transitioning to half-open.
	// Default: 30 seconds
	Timeout time.Duration

	// HalfOpenMaxRequests is the max concurrent requests allowed in half-open state.
	// Default: 1
	HalfOpenMaxRequests int

	// OnStateChange is called when the circuit changes state.
	// Best-effort, must not block.
	OnStateChange func(from, to State)
}

// DefaultConfig returns sensible defaults.
func DefaultConfig() Config {
	return Config{
		FailureThreshold:    5,
		SuccessThreshold:    2,
		Timeout:             30 * time.Second,
		HalfOpenMaxRequests: 1,
	}
}

func (c *Config) normalize() {
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = 5
	}
	if c.SuccessThreshold <= 0 {
		c.SuccessThreshold = 2
	}
	if c.Timeout <= 0 {
		c.Timeout = 30 * time.Second
	}
	if c.HalfOpenMaxRequests <= 0 {
		c.HalfOpenMaxRequests = 1
	}
}

// ============================
// Circuit Breaker
// ============================

// Breaker implements the circuit breaker pattern.
//
// State machine:
//
//	Closed → (failures >= threshold) → Open
//	Open   → (timeout elapsed)      → HalfOpen
//	HalfOpen → (successes >= threshold) → Closed
//	HalfOpen → (any failure)            → Open
//
// Thread-safe via sync.Mutex.
type Breaker struct {
	mu     sync.Mutex
	config Config

	state            State
	failures         int
	successes        int
	halfOpenInflight int32
	lastFailureTime  time.Time
	lastStateChange  time.Time
}

// NewBreaker creates a new circuit breaker.
func NewBreaker(cfg Config) *Breaker {
	cfg.normalize()
	return &Breaker{
		config:          cfg,
		state:           StateClosed,
		lastStateChange: time.Now(),
	}
}

// Allow checks whether a request should be permitted.
//
// Returns nil if allowed, ErrCircuitOpen if the circuit is open.
// Caller MUST call RecordSuccess or RecordFailure after the request completes.
func (b *Breaker) Allow() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		return nil

	case StateOpen:
		// Check if timeout has elapsed
		if time.Since(b.lastStateChange) >= b.config.Timeout {
			b.transitionTo(StateHalfOpen)
			// Allow first probe request
			atomic.AddInt32(&b.halfOpenInflight, 1)
			return nil
		}
		return ErrCircuitOpen

	case StateHalfOpen:
		current := atomic.LoadInt32(&b.halfOpenInflight)
		if int(current) >= b.config.HalfOpenMaxRequests {
			return ErrCircuitOpen
		}
		atomic.AddInt32(&b.halfOpenInflight, 1)
		return nil

	default:
		return ErrCircuitOpen
	}
}

// RecordSuccess records a successful request.
func (b *Breaker) RecordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		b.failures = 0

	case StateHalfOpen:
		atomic.AddInt32(&b.halfOpenInflight, -1)
		b.successes++
		if b.successes >= b.config.SuccessThreshold {
			b.transitionTo(StateClosed)
		}

	case StateOpen:
		// Ignore — shouldn't happen if Allow is used correctly
	}
}

// RecordFailure records a failed request.
func (b *Breaker) RecordFailure() {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		b.failures++
		b.lastFailureTime = time.Now()
		if b.failures >= b.config.FailureThreshold {
			b.transitionTo(StateOpen)
		}

	case StateHalfOpen:
		atomic.AddInt32(&b.halfOpenInflight, -1)
		// Any failure in half-open trips back to open
		b.transitionTo(StateOpen)

	case StateOpen:
		// Already open — just update last failure time
		b.lastFailureTime = time.Now()
	}
}

// State returns the current circuit state.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Counters returns the current failure and success counts.
func (b *Breaker) Counters() (failures, successes int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.failures, b.successes
}

// Reset forces the circuit back to closed state.
func (b *Breaker) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.transitionTo(StateClosed)
}

// transitionTo changes state. Must be called with mu held.
func (b *Breaker) transitionTo(to State) {
	from := b.state
	if from == to {
		return
	}

	b.state = to
	b.failures = 0
	b.successes = 0
	atomic.StoreInt32(&b.halfOpenInflight, 0)
	b.lastStateChange = time.Now()

	if b.config.OnStateChange != nil {
		go safeCallback(b.config.OnStateChange, from, to)
	}
}

// safeCallback invokes the state change callback without crashing.
func safeCallback(fn func(from, to State), from, to State) {
	defer func() { _ = recover() }()
	fn(from, to)
}
