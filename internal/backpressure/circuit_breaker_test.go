// internal/backpressure/circuit_breaker_test.go
package backpressure

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func TestNewCircuitBreaker(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 3,
		SuccessThreshold: 2,
		Timeout:          10 * time.Second,
	})

	if cb.name != "test" {
		t.Errorf("name = %q, want %q", cb.name, "test")
	}
	if !cb.IsClosed() {
		t.Error("expected initial state to be closed")
	}
}

func TestCircuitBreaker_ClosedState(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 5,
	})

	// Requests should pass through
	allowed, notOpen := cb.Allow()
	if !allowed || !notOpen {
		t.Error("expected request to be allowed in closed state")
	}

	cb.RecordSuccess()
	if !cb.IsClosed() {
		t.Error("expected to remain closed after success")
	}
}

func TestCircuitBreaker_OpenOnFailures(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 3,
		Timeout:          1 * time.Hour,
	})

	// Record failures up to threshold
	for i := 0; i < 3; i++ {
		cb.Allow()
		cb.RecordFailure()
	}

	if !cb.IsOpen() {
		t.Error("expected circuit to be open after threshold failures")
	}

	// Requests should be rejected
	allowed, _ := cb.Allow()
	if allowed {
		t.Error("expected request to be rejected in open state")
	}
}

func TestCircuitBreaker_HalfOpenAfterTimeout(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 1,
		Timeout:          50 * time.Millisecond,
	})

	cb.Allow()
	cb.RecordFailure()
	if !cb.IsOpen() {
		t.Error("expected open after failure")
	}

	time.Sleep(60 * time.Millisecond)

	allowed, notOpen := cb.Allow()
	if !allowed || !notOpen {
		t.Error("expected request allowed in half-open state after timeout")
	}
	if !cb.IsHalfOpen() {
		t.Error("expected half-open state after timeout")
	}
}

func TestCircuitBreaker_CloseOnSuccess(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:                "test",
		FailureThreshold:    1,
		SuccessThreshold:    2,
		Timeout:             50 * time.Millisecond,
		HalfOpenMaxRequests: 5,
	})

	// Open the circuit
	cb.Allow()
	cb.RecordFailure()

	// Wait for timeout
	time.Sleep(60 * time.Millisecond)

	// Transition to half-open
	cb.Allow()
	cb.RecordSuccess()
	cb.Allow()
	cb.RecordSuccess()

	if !cb.IsClosed() {
		t.Errorf("expected closed after %d successes, got %v", 2, cb.State())
	}
}

func TestCircuitBreaker_ReopenOnFailure(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 1,
		Timeout:          50 * time.Millisecond,
	})

	// Open
	cb.Allow()
	cb.RecordFailure()

	// Wait for half-open
	time.Sleep(60 * time.Millisecond)

	cb.Allow()
	cb.RecordFailure()

	if !cb.IsOpen() {
		t.Error("expected re-open after failure in half-open state")
	}
}

func TestCircuitBreaker_Execute(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 5,
	})

	// Successful execution
	err := cb.Execute(func() error {
		return nil
	})
	if err != nil {
		t.Errorf("expected no error, got %v", err)
	}

	stats := cb.GetStats()
	if stats.TotalSuccesses != 1 {
		t.Errorf("TotalSuccesses = %d, want 1", stats.TotalSuccesses)
	}

	// Failed execution
	err = cb.Execute(func() error {
		return errors.New("test error")
	})
	if err == nil {
		t.Error("expected error from failed execution")
	}

	stats = cb.GetStats()
	if stats.TotalFailures != 1 {
		t.Errorf("TotalFailures = %d, want 1", stats.TotalFailures)
	}
}

func TestCircuitBreaker_ExecuteWhenOpen(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 1,
		Timeout:          1 * time.Hour,
	})

	// Open the circuit
	cb.Trip()

	err := cb.Execute(func() error {
		return nil
	})
	if err == nil {
		t.Error("expected error when circuit is open")
	}
}

func TestCircuitBreaker_Reset(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 1,
	})

	cb.Allow()
	cb.RecordFailure()
	if !cb.IsOpen() {
		t.Error("expected open")
	}

	cb.Reset()
	if !cb.IsClosed() {
		t.Error("expected closed after reset")
	}
}

func TestCircuitBreaker_Trip(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 100,
	})

	cb.Trip()
	if !cb.IsOpen() {
		t.Error("expected open after trip")
	}
}

func TestCircuitBreaker_StateCallback(t *testing.T) {
	var changes []struct {
		name string
		from CircuitState
		to   CircuitState
	}
	var mu sync.Mutex

	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test",
		FailureThreshold: 1,
		Timeout:          50 * time.Millisecond,
		OnStateChange: func(name string, from, to CircuitState) {
			mu.Lock()
			changes = append(changes, struct {
				name string
				from CircuitState
				to   CircuitState
			}{name, from, to})
			mu.Unlock()
		},
	})

	cb.Allow()
	cb.RecordFailure()

	mu.Lock()
	if len(changes) != 1 {
		t.Errorf("expected 1 state change, got %d", len(changes))
	}
	if len(changes) > 0 && changes[0].to != CircuitOpen {
		t.Errorf("expected transition to Open, got %v", changes[0].to)
	}
	mu.Unlock()
}

func TestCircuitBreaker_HalfOpenLimit(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:                "test",
		FailureThreshold:    1,
		Timeout:             50 * time.Millisecond,
		HalfOpenMaxRequests: 2,
	})

	cb.Allow()
	cb.RecordFailure()
	time.Sleep(60 * time.Millisecond)

	// First two should be allowed
	allowed1, _ := cb.Allow()
	allowed2, _ := cb.Allow()
	allowed3, _ := cb.Allow()

	if !allowed1 {
		t.Error("first half-open request should be allowed")
	}
	if !allowed2 {
		t.Error("second half-open request should be allowed")
	}
	if allowed3 {
		t.Error("third half-open request should be rejected (exceeds max)")
	}
}

func TestCircuitBreaker_Stats(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "test-stats",
		FailureThreshold: 5,
	})

	cb.Allow()
	cb.RecordSuccess()
	cb.Allow()
	cb.RecordFailure()

	stats := cb.GetStats()
	if stats.Name != "test-stats" {
		t.Errorf("Name = %q, want %q", stats.Name, "test-stats")
	}
	if stats.TotalRequests != 2 {
		t.Errorf("TotalRequests = %d, want 2", stats.TotalRequests)
	}
	if stats.TotalSuccesses != 1 {
		t.Errorf("TotalSuccesses = %d, want 1", stats.TotalSuccesses)
	}
	if stats.TotalFailures != 1 {
		t.Errorf("TotalFailures = %d, want 1", stats.TotalFailures)
	}
}

func TestCircuitBreaker_ConcurrentAccess(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name:             "concurrent",
		FailureThreshold: 100,
	})

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			cb.Allow()
			if index%2 == 0 {
				cb.RecordSuccess()
			} else {
				cb.RecordFailure()
			}
		}(i)
	}
	wg.Wait()

	stats := cb.GetStats()
	if stats.TotalRequests != 100 {
		t.Errorf("TotalRequests = %d, want 100", stats.TotalRequests)
	}
}

func TestCircuitState_String(t *testing.T) {
	tests := []struct {
		state    CircuitState
		expected string
	}{
		{CircuitClosed, "closed"},
		{CircuitOpen, "open"},
		{CircuitHalfOpen, "half-open"},
		{CircuitState(99), "unknown(99)"},
	}

	for _, tt := range tests {
		if got := tt.state.String(); got != tt.expected {
			t.Errorf("CircuitState(%d).String() = %q, want %q", int(tt.state), got, tt.expected)
		}
	}
}
