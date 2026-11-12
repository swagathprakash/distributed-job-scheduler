package resilience

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// State represents the circuit breaker status.
type State int

const (
	// StateClosed allows requests to pass through normally.
	StateClosed State = iota
	// StateHalfOpen permits limited probe requests to test backend health.
	StateHalfOpen
	// StateOpen fails requests immediately without hitting backend.
	StateOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateHalfOpen:
		return "HALF_OPEN"
	case StateOpen:
		return "OPEN"
	default:
		return "UNKNOWN"
	}
}

// ErrCircuitOpen is returned when the circuit breaker is in OPEN state.
var ErrCircuitOpen = errors.New("circuit breaker is open")

// CircuitBreakerConfig configures a CircuitBreaker instance.
type CircuitBreakerConfig struct {
	Name             string
	FailureThreshold uint32                                  // Consecutive failures to trip to OPEN (default: 5)
	SuccessThreshold uint32                                  // Consecutive successes in HALF_OPEN to trip to CLOSED (default: 1)
	OpenTimeout      time.Duration                           // Cooldown period before trying HALF_OPEN (default: 10s)
	OnStateChange    func(name string, from State, to State) // Optional callback on state transitions
}

func (c CircuitBreakerConfig) withDefaults() CircuitBreakerConfig {
	cfg := c
	if cfg.FailureThreshold == 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.SuccessThreshold == 0 {
		cfg.SuccessThreshold = 1
	}
	if cfg.OpenTimeout <= 0 {
		cfg.OpenTimeout = 10 * time.Second
	}
	return cfg
}

// CircuitBreaker manages execution state and protects against downstream failures.
type CircuitBreaker struct {
	cfg                CircuitBreakerConfig
	mu                 sync.RWMutex
	state              State
	consecutiveFails   uint32
	consecutiveSuccess uint32
	openedAt           time.Time
	halfOpenInFlight   bool
}

// NewCircuitBreaker creates a new CircuitBreaker.
func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	return &CircuitBreaker{
		cfg:   cfg.withDefaults(),
		state: StateClosed,
	}
}

// Name returns the circuit breaker name.
func (cb *CircuitBreaker) Name() string {
	return cb.cfg.Name
}

// State returns the current State of the circuit breaker.
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.checkOpenTimeoutLocked(time.Now())
	return cb.state
}

// checkOpenTimeoutLocked transitions from Open to HalfOpen if timeout elapsed. Must hold cb.mu.
func (cb *CircuitBreaker) checkOpenTimeoutLocked(now time.Time) {
	if cb.state == StateOpen && now.Sub(cb.openedAt) >= cb.cfg.OpenTimeout {
		cb.transitionLocked(StateHalfOpen)
	}
}

func (cb *CircuitBreaker) transitionLocked(next State) {
	prev := cb.state
	if prev == next {
		return
	}

	cb.state = next
	cb.consecutiveFails = 0
	cb.consecutiveSuccess = 0
	cb.halfOpenInFlight = false

	if next == StateOpen {
		cb.openedAt = time.Now()
	}

	if cb.cfg.OnStateChange != nil {
		go cb.cfg.OnStateChange(cb.cfg.Name, prev, next)
	}
}

// beforeCall determines if the request is permitted to proceed.
func (cb *CircuitBreaker) beforeCall() error {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	now := time.Now()
	cb.checkOpenTimeoutLocked(now)

	switch cb.state {
	case StateClosed:
		return nil
	case StateOpen:
		return fmt.Errorf("%w: circuit '%s' is open (cooldown remaining: %v)",
			ErrCircuitOpen,
			cb.cfg.Name,
			cb.cfg.OpenTimeout-now.Sub(cb.openedAt).Truncate(time.Millisecond),
		)
	case StateHalfOpen:
		if cb.halfOpenInFlight {
			return fmt.Errorf("%w: circuit '%s' is half-open; probe request already in flight",
				ErrCircuitOpen,
				cb.cfg.Name,
			)
		}
		cb.halfOpenInFlight = true
		return nil
	default:
		return nil
	}
}

// afterCall records success or failure to advance state machine.
func (cb *CircuitBreaker) afterCall(err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.state == StateHalfOpen {
		cb.halfOpenInFlight = false
	}

	if err != nil {
		switch cb.state {
		case StateClosed:
			cb.consecutiveFails++
			if cb.consecutiveFails >= cb.cfg.FailureThreshold {
				cb.transitionLocked(StateOpen)
			}
		case StateHalfOpen:
			// Probe failed: immediately return to open state
			cb.transitionLocked(StateOpen)
		case StateOpen:
			// Already open
		}
		return
	}

	// Success
	switch cb.state {
	case StateClosed:
		cb.consecutiveFails = 0
	case StateHalfOpen:
		cb.consecutiveSuccess++
		if cb.consecutiveSuccess >= cb.cfg.SuccessThreshold {
			cb.transitionLocked(StateClosed)
		}
	case StateOpen:
		// Not expected, but reset if somehow succeeded
		cb.transitionLocked(StateClosed)
	}
}

// Execute runs the protected operation through the circuit breaker.
func (cb *CircuitBreaker) Execute(ctx context.Context, op func(ctx context.Context) error) error {
	if err := cb.beforeCall(); err != nil {
		return err
	}

	err := op(ctx)
	cb.afterCall(err)
	return err
}

// Trip forces the circuit breaker into OPEN state (useful in testing or manual operational intervention).
func (cb *CircuitBreaker) Trip() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.transitionLocked(StateOpen)
}

// Reset forces the circuit breaker back into CLOSED state.
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.transitionLocked(StateClosed)
}

// Counts returns (consecutiveFailures, consecutiveSuccesses).
func (cb *CircuitBreaker) Counts() (uint32, uint32) {
	cb.mu.RLock()
	defer cb.mu.RUnlock()
	return cb.consecutiveFails, cb.consecutiveSuccess
}

// WithCircuitBreaker wraps an operation with a circuit breaker.
func WithCircuitBreaker(cb *CircuitBreaker, op func(ctx context.Context) error) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		return cb.Execute(ctx, op)
	}
}

// WithCircuitBreakerResult wraps an operation returning (T, error) with a circuit breaker.
func WithCircuitBreakerResult[T any](cb *CircuitBreaker, op func(ctx context.Context) (T, error)) func(ctx context.Context) (T, error) {
	return func(ctx context.Context) (T, error) {
		var res T
		err := cb.Execute(ctx, func(ctx context.Context) error {
			var opErr error
			res, opErr = op(ctx)
			return opErr
		})
		return res, err
	}
}
