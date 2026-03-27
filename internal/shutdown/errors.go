package shutdown

import (
	"fmt"
	"strings"
	"sync"
	"time"
)

// ErrorSeverity classifies how serious a shutdown error is.
type ErrorSeverity int

const (
	// SeverityInfo means the event is informational; no action required.
	SeverityInfo ErrorSeverity = iota
	// SeverityWarning means a non-critical issue that should be logged.
	SeverityWarning
	// SeverityError means a component failed but the system can continue shutting down.
	SeverityError
	// SeverityFatal means the error warrants aborting remaining shutdown steps.
	SeverityFatal
)

func (s ErrorSeverity) String() string {
	switch s {
	case SeverityInfo:
		return "info"
	case SeverityWarning:
		return "warning"
	case SeverityError:
		return "error"
	case SeverityFatal:
		return "fatal"
	default:
		return "unknown"
	}
}

// ShutdownError records a single error event during shutdown.
type ShutdownError struct {
	Component string
	Operation string
	Err       error
	Severity  ErrorSeverity
	Timestamp time.Time
}

// Error implements the error interface.
func (e ShutdownError) Error() string {
	return fmt.Sprintf("[%s] %s/%s: %v", e.Severity, e.Component, e.Operation, e.Err)
}

// ErrorHandler aggregates and classifies errors across the full shutdown sequence.
type ErrorHandler struct {
	errors  []ShutdownError
	mu      sync.Mutex
	onError func(ShutdownError)
}

// NewErrorHandler returns an ErrorHandler ready for use.
func NewErrorHandler() *ErrorHandler {
	return &ErrorHandler{}
}

// OnError registers a callback invoked synchronously for every recorded error.
func (h *ErrorHandler) OnError(fn func(ShutdownError)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.onError = fn
}

// Record stores a ShutdownError and fires the registered callback.
func (h *ErrorHandler) Record(err ShutdownError) {
	if err.Timestamp.IsZero() {
		err.Timestamp = time.Now()
	}
	h.mu.Lock()
	h.errors = append(h.errors, err)
	cb := h.onError
	h.mu.Unlock()

	if cb != nil {
		cb(err)
	}
}

// HasErrors returns true if any error (any severity) has been recorded.
func (h *ErrorHandler) HasErrors() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.errors) > 0
}

// HasFatal returns true if at least one fatal-severity error has been recorded.
func (h *ErrorHandler) HasFatal() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, e := range h.errors {
		if e.Severity == SeverityFatal {
			return true
		}
	}
	return false
}

// GetAll returns a copy of every recorded error.
func (h *ErrorHandler) GetAll() []ShutdownError {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]ShutdownError, len(h.errors))
	copy(out, h.errors)
	return out
}

// GetByComponent returns errors for the named component.
func (h *ErrorHandler) GetByComponent(name string) []ShutdownError {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []ShutdownError
	for _, e := range h.errors {
		if e.Component == name {
			out = append(out, e)
		}
	}
	return out
}

// GetBySeverity returns all errors at the given severity level.
func (h *ErrorHandler) GetBySeverity(severity ErrorSeverity) []ShutdownError {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []ShutdownError
	for _, e := range h.errors {
		if e.Severity == severity {
			out = append(out, e)
		}
	}
	return out
}

// Count returns the total number of recorded errors.
func (h *ErrorHandler) Count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.errors)
}

// Summary returns a human-readable multi-line summary of all recorded errors.
func (h *ErrorHandler) Summary() string {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.errors) == 0 {
		return "no errors"
	}
	var b strings.Builder
	for _, e := range h.errors {
		b.WriteString(fmt.Sprintf("  [%s] %s/%s: %v\n", e.Severity, e.Component, e.Operation, e.Err))
	}
	return b.String()
}

// Clear removes all recorded errors.
func (h *ErrorHandler) Clear() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.errors = h.errors[:0]
}

// Error implements the error interface, returning the full summary.
func (h *ErrorHandler) Error() string {
	return h.Summary()
}

// ClassifyComponentError maps a component failure to the appropriate severity
// based on whether the component is declared critical and whether the error
// is a context timeout.
func ClassifyComponentError(err error, critical bool, timedOut bool) ErrorSeverity {
	if err == nil {
		return SeverityInfo
	}
	if timedOut {
		if critical {
			return SeverityFatal
		}
		return SeverityWarning
	}
	if critical {
		return SeverityFatal
	}
	return SeverityError
}
