package shutdown_test

import (
	"errors"
	"testing"
	"time"

	"streaming-platform-go/internal/shutdown"
)

func TestNewErrorHandler(t *testing.T) {
	h := shutdown.NewErrorHandler()
	if h == nil {
		t.Fatal("expected non-nil handler")
	}
	if h.HasErrors() {
		t.Error("expected no errors on creation")
	}
}

func TestErrorHandler_Record(t *testing.T) {
	h := shutdown.NewErrorHandler()
	h.Record(shutdown.ShutdownError{
		Component: "Broker",
		Operation: "Shutdown",
		Err:       errors.New("connection refused"),
		Severity:  shutdown.SeverityError,
		Timestamp: time.Now(),
	})
	if !h.HasErrors() {
		t.Error("expected errors after Record")
	}
	if h.Count() != 1 {
		t.Errorf("expected count 1, got %d", h.Count())
	}
}

func TestErrorHandler_HasFatal(t *testing.T) {
	h := shutdown.NewErrorHandler()
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityWarning})
	if h.HasFatal() {
		t.Error("should not be fatal")
	}
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityFatal})
	if !h.HasFatal() {
		t.Error("expected fatal")
	}
}

func TestErrorHandler_GetByComponent(t *testing.T) {
	h := shutdown.NewErrorHandler()
	h.Record(shutdown.ShutdownError{Component: "A", Err: errors.New("e1"), Severity: shutdown.SeverityError})
	h.Record(shutdown.ShutdownError{Component: "B", Err: errors.New("e2"), Severity: shutdown.SeverityError})
	h.Record(shutdown.ShutdownError{Component: "A", Err: errors.New("e3"), Severity: shutdown.SeverityWarning})

	a := h.GetByComponent("A")
	if len(a) != 2 {
		t.Errorf("expected 2 for component A, got %d", len(a))
	}
}

func TestErrorHandler_GetBySeverity(t *testing.T) {
	h := shutdown.NewErrorHandler()
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityWarning})
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityWarning})
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityError})

	warns := h.GetBySeverity(shutdown.SeverityWarning)
	if len(warns) != 2 {
		t.Errorf("expected 2 warnings, got %d", len(warns))
	}
}

func TestErrorHandler_Summary(t *testing.T) {
	h := shutdown.NewErrorHandler()
	if s := h.Summary(); s != "no errors" {
		t.Errorf("unexpected empty summary: %q", s)
	}
	h.Record(shutdown.ShutdownError{
		Component: "X",
		Operation: "Shutdown",
		Err:       errors.New("boom"),
		Severity:  shutdown.SeverityError,
	})
	s := h.Summary()
	if s == "no errors" {
		t.Error("expected non-empty summary")
	}
}

func TestErrorHandler_Clear(t *testing.T) {
	h := shutdown.NewErrorHandler()
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityError})
	h.Clear()
	if h.HasErrors() {
		t.Error("expected no errors after Clear")
	}
}

func TestErrorHandler_Callback(t *testing.T) {
	h := shutdown.NewErrorHandler()
	var called int
	h.OnError(func(e shutdown.ShutdownError) { called++ })
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityError})
	h.Record(shutdown.ShutdownError{Err: errors.New("e"), Severity: shutdown.SeverityWarning})
	if called != 2 {
		t.Errorf("expected callback 2 times, got %d", called)
	}
}

func TestShutdownError_Error(t *testing.T) {
	e := shutdown.ShutdownError{
		Component: "Broker",
		Operation: "Shutdown",
		Err:       errors.New("timeout"),
		Severity:  shutdown.SeverityError,
	}
	s := e.Error()
	if s == "" {
		t.Error("expected non-empty Error() string")
	}
}

func TestClassifyComponentError(t *testing.T) {
	cases := []struct {
		err      error
		critical bool
		timedOut bool
		want     shutdown.ErrorSeverity
	}{
		{nil, false, false, shutdown.SeverityInfo},
		{errors.New("e"), true, false, shutdown.SeverityFatal},
		{errors.New("e"), false, false, shutdown.SeverityError},
		{errors.New("e"), true, true, shutdown.SeverityFatal},
		{errors.New("e"), false, true, shutdown.SeverityWarning},
	}
	for _, tc := range cases {
		got := shutdown.ClassifyComponentError(tc.err, tc.critical, tc.timedOut)
		if got != tc.want {
			t.Errorf("ClassifyComponentError(%v, %v, %v) = %v; want %v",
				tc.err, tc.critical, tc.timedOut, got, tc.want)
		}
	}
}
