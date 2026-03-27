// internal/backpressure/circuit_breaker.go
package backpressure

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ============================================================================
// Circuit State Types
// ============================================================================

// CircuitState represents the state of a circuit breaker
type CircuitState int32

const (
	CircuitClosed   CircuitState = iota // Normal operation
	CircuitOpen                         // Failing, reject requests
	CircuitHalfOpen                     // Testing, limited requests
)

func (cs CircuitState) String() string {
	switch cs {
	case CircuitClosed:
		return "closed"
	case CircuitOpen:
		return "open"
	case CircuitHalfOpen:
		return "half-open"
	default:
		return fmt.Sprintf("unknown(%d)", int(cs))
	}
}

// ============================================================================
// Circuit Breaker Config
// ============================================================================

// CircuitBreakerConfig holds configuration for a circuit breaker
type CircuitBreakerConfig struct {
	Name                string
	FailureThreshold    int64
	SuccessThreshold    int64
	Timeout             time.Duration
	HalfOpenMaxRequests int64
	OnStateChange       func(name string, from, to CircuitState)
}

// ============================================================================
// Circuit Breaker Stats
// ============================================================================

// CircuitBreakerStats holds statistics for a circuit breaker
type CircuitBreakerStats struct {
	Name                 string
	State                CircuitState
	TotalRequests        int64
	TotalFailures        int64
	TotalSuccesses       int64
	ConsecutiveFailures  int64
	ConsecutiveSuccesses int64
	LastFailure          time.Time
	LastStateChange      time.Time
	TimesOpened          int64
	TimesClosed          int64
}

// ============================================================================
// Circuit Breaker
// ============================================================================

// CircuitBreaker implements the circuit breaker pattern
type CircuitBreaker struct {
	name             string
	state            atomic.Int32
	failureCount     atomic.Int64
	successCount     atomic.Int64
	failureThreshold int64
	successThreshold int64
	timeout          time.Duration
	lastFailure      time.Time
	lastStateChange  time.Time
	halfOpenMax      int64
	halfOpenCount    atomic.Int64
	onStateChange    func(name string, from, to CircuitState)
	mu               sync.RWMutex

	// Stats
	totalRequests  atomic.Int64
	totalFailures  atomic.Int64
	totalSuccesses atomic.Int64
	timesOpened    atomic.Int64
	timesClosed    atomic.Int64
}

// NewCircuitBreaker creates a new circuit breaker with the given config
func NewCircuitBreaker(config CircuitBreakerConfig) *CircuitBreaker {
	if config.FailureThreshold <= 0 {
		config.FailureThreshold = 5
	}
	if config.SuccessThreshold <= 0 {
		config.SuccessThreshold = 3
	}
	if config.Timeout <= 0 {
		config.Timeout = 30 * time.Second
	}
	if config.HalfOpenMaxRequests <= 0 {
		config.HalfOpenMaxRequests = 3
	}

	cb := &CircuitBreaker{
		name:             config.Name,
		failureThreshold: config.FailureThreshold,
		successThreshold: config.SuccessThreshold,
		timeout:          config.Timeout,
		halfOpenMax:      config.HalfOpenMaxRequests,
		onStateChange:    config.OnStateChange,
		lastStateChange:  time.Now(),
	}
	cb.state.Store(int32(CircuitClosed))
	return cb
}

// Execute runs a function through the circuit breaker
func (cb *CircuitBreaker) Execute(fn func() error) error {
	allowed, err := cb.Allow()
	if !err {
		return fmt.Errorf("circuit breaker %s is open", cb.name)
	}
	if !allowed {
		return fmt.Errorf("circuit breaker %s is open", cb.name)
	}

	fnErr := fn()
	if fnErr != nil {
		cb.RecordFailure()
		return fnErr
	}

	cb.RecordSuccess()
	return nil
}

// Allow checks if a request is allowed through the circuit breaker.
// Returns (allowed, notOpen). If the breaker is open and timeout hasn't elapsed, returns (false, false).
func (cb *CircuitBreaker) Allow() (bool, bool) {
	cb.totalRequests.Add(1)

	state := CircuitState(cb.state.Load())

	switch state {
	case CircuitClosed:
		return true, true

	case CircuitOpen:
		cb.mu.RLock()
		lastFailure := cb.lastFailure
		cb.mu.RUnlock()

		// Check if timeout elapsed, transition to half-open
		if time.Since(lastFailure) >= cb.timeout {
			cb.transitionTo(CircuitHalfOpen)
			return cb.allowHalfOpen()
		}
		return false, false

	case CircuitHalfOpen:
		return cb.allowHalfOpen()

	default:
		return false, false
	}
}

func (cb *CircuitBreaker) allowHalfOpen() (bool, bool) {
	current := cb.halfOpenCount.Add(1)
	if current > cb.halfOpenMax {
		cb.halfOpenCount.Add(-1)
		return false, false
	}
	return true, true
}

// RecordSuccess records a successful operation
func (cb *CircuitBreaker) RecordSuccess() {
	cb.totalSuccesses.Add(1)
	cb.failureCount.Store(0)
	cb.successCount.Add(1)

	state := CircuitState(cb.state.Load())
	if state == CircuitHalfOpen {
		if cb.successCount.Load() >= cb.successThreshold {
			cb.transitionTo(CircuitClosed)
		}
	}
}

// RecordFailure records a failed operation
func (cb *CircuitBreaker) RecordFailure() {
	cb.totalFailures.Add(1)
	cb.successCount.Store(0)
	cb.failureCount.Add(1)

	cb.mu.Lock()
	cb.lastFailure = time.Now()
	cb.mu.Unlock()

	state := CircuitState(cb.state.Load())

	switch state {
	case CircuitClosed:
		if cb.failureCount.Load() >= cb.failureThreshold {
			cb.transitionTo(CircuitOpen)
		}
	case CircuitHalfOpen:
		cb.transitionTo(CircuitOpen)
	}
}

// State returns the current circuit breaker state
func (cb *CircuitBreaker) State() CircuitState {
	return CircuitState(cb.state.Load())
}

// IsOpen returns true if the breaker is open
func (cb *CircuitBreaker) IsOpen() bool {
	return CircuitState(cb.state.Load()) == CircuitOpen
}

// IsClosed returns true if the breaker is closed
func (cb *CircuitBreaker) IsClosed() bool {
	return CircuitState(cb.state.Load()) == CircuitClosed
}

// IsHalfOpen returns true if the breaker is half-open
func (cb *CircuitBreaker) IsHalfOpen() bool {
	return CircuitState(cb.state.Load()) == CircuitHalfOpen
}

// Reset forces the circuit breaker to the closed state
func (cb *CircuitBreaker) Reset() {
	cb.transitionTo(CircuitClosed)
	cb.failureCount.Store(0)
	cb.successCount.Store(0)
	cb.halfOpenCount.Store(0)
}

// Trip forces the circuit breaker to the open state
func (cb *CircuitBreaker) Trip() {
	cb.transitionTo(CircuitOpen)
	cb.mu.Lock()
	cb.lastFailure = time.Now()
	cb.mu.Unlock()
}

// GetStats returns the circuit breaker statistics
func (cb *CircuitBreaker) GetStats() CircuitBreakerStats {
	cb.mu.RLock()
	lastFailure := cb.lastFailure
	lastStateChange := cb.lastStateChange
	cb.mu.RUnlock()

	return CircuitBreakerStats{
		Name:                 cb.name,
		State:                CircuitState(cb.state.Load()),
		TotalRequests:        cb.totalRequests.Load(),
		TotalFailures:        cb.totalFailures.Load(),
		TotalSuccesses:       cb.totalSuccesses.Load(),
		ConsecutiveFailures:  cb.failureCount.Load(),
		ConsecutiveSuccesses: cb.successCount.Load(),
		LastFailure:          lastFailure,
		LastStateChange:      lastStateChange,
		TimesOpened:          cb.timesOpened.Load(),
		TimesClosed:          cb.timesClosed.Load(),
	}
}

// transitionTo changes the state of the circuit breaker
func (cb *CircuitBreaker) transitionTo(newState CircuitState) {
	oldState := CircuitState(cb.state.Load())
	if oldState == newState {
		return
	}

	cb.state.Store(int32(newState))
	cb.halfOpenCount.Store(0)
	cb.successCount.Store(0)

	cb.mu.Lock()
	cb.lastStateChange = time.Now()
	cb.mu.Unlock()

	if newState == CircuitOpen {
		cb.timesOpened.Add(1)
	} else if newState == CircuitClosed {
		cb.timesClosed.Add(1)
		cb.failureCount.Store(0)
	}

	if cb.onStateChange != nil {
		cb.onStateChange(cb.name, oldState, newState)
	}
}
