// internal/backpressure/load_shedder_test.go
package backpressure

import (
	"testing"
	"time"

	"streaming-platform-go/internal/models"
)

func newTestEventWithType(eventType string) *models.Event {
	return &models.Event{
		ID:        "test-1",
		Type:      eventType,
		StreamID:  "test-stream",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "value"},
	}
}

func defaultTestShedder() *LoadShedder {
	return NewLoadShedder(LoadShedderConfig{
		Name:    "test",
		Enabled: true,
		PriorityRules: []PriorityRule{
			{Name: "system", Field: "type", Pattern: "system.*", Priority: PriorityCritical},
			{Name: "payment", Field: "type", Pattern: "payment.*", Priority: PriorityHigh},
			{Name: "user", Field: "type", Pattern: "user.*", Priority: PriorityMedium},
			{Name: "analytics", Field: "type", Pattern: "analytics.*", Priority: PriorityLow},
			{Name: "debug", Field: "type", Pattern: "debug.*", Priority: PriorityBestEffort},
		},
		ShedPolicy:      DefaultShedPolicy(),
		DefaultPriority: PriorityMedium,
	})
}

func TestNewLoadShedder(t *testing.T) {
	ls := defaultTestShedder()
	if ls.name != "test" {
		t.Errorf("name = %q, want %q", ls.name, "test")
	}
	if !ls.enabled {
		t.Error("expected enabled")
	}
}

func TestLoadShedder_AcceptAll(t *testing.T) {
	ls := defaultTestShedder()

	events := []*models.Event{
		newTestEventWithType("system.start"),
		newTestEventWithType("payment.process"),
		newTestEventWithType("user.login"),
		newTestEventWithType("analytics.pageview"),
		newTestEventWithType("debug.trace"),
	}

	for _, event := range events {
		if !ls.ShouldAccept(event, PressureNone) {
			t.Errorf("expected all events accepted under PressureNone, rejected %q", event.Type)
		}
	}
}

func TestLoadShedder_ShedBestEffort(t *testing.T) {
	ls := defaultTestShedder()

	// At medium pressure, best-effort should be shed
	if ls.ShouldAccept(newTestEventWithType("debug.trace"), PressureMedium) {
		t.Error("expected best-effort event to be shed at PressureMedium")
	}

	// Regular events should still be accepted
	if !ls.ShouldAccept(newTestEventWithType("user.login"), PressureMedium) {
		t.Error("expected medium-priority event to be accepted at PressureMedium")
	}
}

func TestLoadShedder_ShedLow(t *testing.T) {
	ls := defaultTestShedder()

	// At high pressure, low priority should be shed
	if ls.ShouldAccept(newTestEventWithType("analytics.pageview"), PressureHigh) {
		t.Error("expected low-priority event to be shed at PressureHigh")
	}

	// Best-effort should also be shed
	if ls.ShouldAccept(newTestEventWithType("debug.trace"), PressureHigh) {
		t.Error("expected best-effort event to be shed at PressureHigh")
	}

	// Medium and above should pass
	if !ls.ShouldAccept(newTestEventWithType("user.login"), PressureHigh) {
		t.Error("expected medium-priority event to be accepted at PressureHigh")
	}
}

func TestLoadShedder_ShedMedium(t *testing.T) {
	ls := defaultTestShedder()

	// At critical pressure, medium priority should be shed
	if ls.ShouldAccept(newTestEventWithType("user.login"), PressureCritical) {
		t.Error("expected medium-priority event to be shed at PressureCritical")
	}
}

func TestLoadShedder_NeverShedCritical(t *testing.T) {
	ls := defaultTestShedder()

	// Critical events should never be shed
	if !ls.ShouldAccept(newTestEventWithType("system.start"), PressureCritical) {
		t.Error("expected critical event to be accepted even at PressureCritical")
	}
}

func TestLoadShedder_NeverShedHigh(t *testing.T) {
	ls := defaultTestShedder()

	// High priority events with default policy (threshold=100) should survive all pressures
	if !ls.ShouldAccept(newTestEventWithType("payment.process"), PressureCritical) {
		t.Error("expected high-priority event to be accepted at PressureCritical")
	}
}

func TestLoadShedder_AssignPriority(t *testing.T) {
	ls := defaultTestShedder()

	tests := []struct {
		eventType string
		expected  EventPriority
	}{
		{"system.startup", PriorityCritical},
		{"payment.charge", PriorityHigh},
		{"user.signup", PriorityMedium},
		{"analytics.click", PriorityLow},
		{"debug.verbose", PriorityBestEffort},
	}

	for _, tt := range tests {
		event := newTestEventWithType(tt.eventType)
		priority := ls.AssignPriority(event)
		if priority != tt.expected {
			t.Errorf("AssignPriority(%q) = %v, want %v", tt.eventType, priority, tt.expected)
		}
	}
}

func TestLoadShedder_DefaultPriority(t *testing.T) {
	ls := defaultTestShedder()

	// Event type that matches no rules
	event := newTestEventWithType("unknown.event")
	priority := ls.AssignPriority(event)

	if priority != PriorityMedium {
		t.Errorf("expected default priority Medium, got %v", priority)
	}
}

func TestLoadShedder_MultipleRules(t *testing.T) {
	ls := NewLoadShedder(LoadShedderConfig{
		Name:    "multi",
		Enabled: true,
		PriorityRules: []PriorityRule{
			{Name: "system", Field: "type", Pattern: "system.*", Priority: PriorityCritical},
			{Name: "all_system", Field: "type", Pattern: "system*", Priority: PriorityHigh},
		},
		ShedPolicy:      DefaultShedPolicy(),
		DefaultPriority: PriorityMedium,
	})

	// First matching rule should win
	event := newTestEventWithType("system.start")
	priority := ls.AssignPriority(event)
	if priority != PriorityCritical {
		t.Errorf("expected first matching rule (Critical), got %v", priority)
	}
}

func TestLoadShedder_AddRule(t *testing.T) {
	ls := NewLoadShedder(LoadShedderConfig{
		Name:            "test",
		Enabled:         true,
		ShedPolicy:      DefaultShedPolicy(),
		DefaultPriority: PriorityMedium,
	})

	ls.AddRule(PriorityRule{
		Name:     "system",
		Field:    "type",
		Pattern:  "system.*",
		Priority: PriorityCritical,
	})

	priority := ls.AssignPriority(newTestEventWithType("system.start"))
	if priority != PriorityCritical {
		t.Errorf("expected Critical after adding rule, got %v", priority)
	}
}

func TestLoadShedder_RemoveRule(t *testing.T) {
	ls := defaultTestShedder()

	err := ls.RemoveRule("system")
	if err != nil {
		t.Errorf("unexpected error removing rule: %v", err)
	}

	// Now system events should get default priority
	priority := ls.AssignPriority(newTestEventWithType("system.start"))
	if priority != PriorityMedium {
		t.Errorf("expected default priority after removing system rule, got %v", priority)
	}

	// Removing non-existent rule should return error
	err = ls.RemoveRule("nonexistent")
	if err == nil {
		t.Error("expected error removing non-existent rule")
	}
}

func TestLoadShedder_Stats(t *testing.T) {
	ls := defaultTestShedder()

	ls.ShouldAccept(newTestEventWithType("system.start"), PressureNone)
	ls.ShouldAccept(newTestEventWithType("debug.trace"), PressureMedium)

	stats := ls.GetStats()
	if stats.EventsEvaluated != 2 {
		t.Errorf("EventsEvaluated = %d, want 2", stats.EventsEvaluated)
	}
	if stats.EventsAccepted != 1 {
		t.Errorf("EventsAccepted = %d, want 1", stats.EventsAccepted)
	}
	if stats.EventsShed != 1 {
		t.Errorf("EventsShed = %d, want 1", stats.EventsShed)
	}
}

func TestLoadShedder_StatsPerPriority(t *testing.T) {
	ls := defaultTestShedder()

	ls.ShouldAccept(newTestEventWithType("system.start"), PressureCritical)   // accepted (critical)
	ls.ShouldAccept(newTestEventWithType("payment.charge"), PressureCritical) // accepted (high)
	ls.ShouldAccept(newTestEventWithType("user.login"), PressureCritical)     // shed (medium)
	ls.ShouldAccept(newTestEventWithType("debug.trace"), PressureCritical)    // shed (best-effort)

	stats := ls.GetStats()
	if stats.AcceptedByPriority[PriorityCritical] != 1 {
		t.Errorf("accepted critical = %d, want 1", stats.AcceptedByPriority[PriorityCritical])
	}
	if stats.AcceptedByPriority[PriorityHigh] != 1 {
		t.Errorf("accepted high = %d, want 1", stats.AcceptedByPriority[PriorityHigh])
	}
	if stats.ShedByPriority[PriorityMedium] != 1 {
		t.Errorf("shed medium = %d, want 1", stats.ShedByPriority[PriorityMedium])
	}
	if stats.ShedByPriority[PriorityBestEffort] != 1 {
		t.Errorf("shed best_effort = %d, want 1", stats.ShedByPriority[PriorityBestEffort])
	}
}

func TestLoadShedder_Disabled(t *testing.T) {
	ls := NewLoadShedder(LoadShedderConfig{
		Name:    "disabled",
		Enabled: false,
	})

	// Even at critical pressure, disabled shedder should accept all
	if !ls.ShouldAccept(newTestEventWithType("debug.trace"), PressureCritical) {
		t.Error("disabled shedder should accept all events")
	}
}

func TestEventPriority_String(t *testing.T) {
	tests := []struct {
		priority EventPriority
		expected string
	}{
		{PriorityCritical, "critical"},
		{PriorityHigh, "high"},
		{PriorityMedium, "medium"},
		{PriorityLow, "low"},
		{PriorityBestEffort, "best_effort"},
		{EventPriority(99), "unknown"},
	}

	for _, tt := range tests {
		if got := tt.priority.String(); got != tt.expected {
			t.Errorf("EventPriority(%d).String() = %q, want %q", int(tt.priority), got, tt.expected)
		}
	}
}

func TestParseEventPriority(t *testing.T) {
	tests := []struct {
		input    string
		expected EventPriority
	}{
		{"critical", PriorityCritical},
		{"high", PriorityHigh},
		{"medium", PriorityMedium},
		{"low", PriorityLow},
		{"best_effort", PriorityBestEffort},
		{"unknown", PriorityMedium},
	}

	for _, tt := range tests {
		if got := ParseEventPriority(tt.input); got != tt.expected {
			t.Errorf("ParseEventPriority(%q) = %v, want %v", tt.input, got, tt.expected)
		}
	}
}
