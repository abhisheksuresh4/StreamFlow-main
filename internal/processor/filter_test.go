package processor

import (
	"context"
	"testing"
	"time"

	"streaming-platform-go/internal/models"
)

// ============================================================================
// FilterProcessor — Accessor and Field-Path Coverage
// ============================================================================

func TestFilterProcessor_Name(t *testing.T) {
	fp, _ := NewFilterProcessor("my_filter", FilterModeInclude, nil)
	if fp.Name() != "my_filter" {
		t.Error("Name mismatch")
	}
}

func TestFilterProcessor_EnableDisable(t *testing.T) {
	fp, _ := NewFilterProcessor("f", FilterModeInclude, nil)

	if !fp.IsEnabled() {
		t.Error("Should be enabled by default")
	}

	fp.Disable()
	if fp.IsEnabled() {
		t.Error("Should be disabled after Disable()")
	}

	// When disabled, Process should pass event through
	evt := createEvent(map[string]interface{}{"a": 1})
	out, err := fp.Process(context.Background(), evt)
	if err != nil || out == nil {
		t.Errorf("Disabled filter should pass through, got err=%v", err)
	}

	fp.Enable()
	if !fp.IsEnabled() {
		t.Error("Should be enabled after Enable()")
	}
}

func TestFilterProcessor_GetStats(t *testing.T) {
	fp, _ := NewFilterProcessor("f", FilterModeInclude, []FilterRule{
		{Field: "payload.v", Operator: OpEquals, Value: "yes"},
	})

	fp.Process(context.Background(), createEvent(map[string]interface{}{"v": "yes"}))
	fp.Process(context.Background(), createEvent(map[string]interface{}{"v": "no"}))

	stats := fp.GetStats()
	if stats.ProcessedCount != 1 {
		t.Errorf("Expected 1 processed, got %d", stats.ProcessedCount)
	}
	if stats.FilteredCount != 1 {
		t.Errorf("Expected 1 filtered, got %d", stats.FilteredCount)
	}
	if stats.LastProcessed == "" {
		t.Error("LastProcessed should be set")
	}
}

// ============================================================================
// getFieldValue — Top-Level Field Resolution
// ============================================================================

func TestGetFieldValue_TopLevelFields(t *testing.T) {
	evt := &models.Event{
		ID:        "id-123",
		Type:      "click",
		StreamID:  "stream-abc",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"key": "val"},
		Metadata: models.EventMetadata{
			RequestID: "req-1",
			Source:    "web",
			Tags:      map[string]string{"env": "prod"},
		},
	}

	tests := []struct {
		path   string
		expect interface{}
		exists bool
	}{
		{"id", "id-123", true},
		{"type", "click", true},
		{"stream_id", "stream-abc", true},
		{"timestamp", evt.Timestamp, true},
		{"metadata", evt.Metadata, true},
		{"metadata.request_id", "req-1", true},
		{"metadata.source", "web", true},
		{"metadata.tags", evt.Metadata.Tags, true},
		{"metadata.tags.env", "prod", true},
		{"metadata.tags.missing", nil, false},
		{"payload", evt.Payload, true},
		{"payload.key", "val", true},
		{"payload.missing", nil, false},
		{"nonexistent", nil, false},
		{"", nil, false},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			val, exists := getFieldValue(evt, tt.path)
			if exists != tt.exists {
				t.Errorf("path %q: expected exists=%v, got %v (val=%v)", tt.path, tt.exists, exists, val)
			}
		})
	}
}

// ============================================================================
// Filter with Default/Invalid Mode
// ============================================================================

func TestFilterProcessor_InvalidMode(t *testing.T) {
	fp, _ := NewFilterProcessor("f", FilterMode("bogus"), []FilterRule{
		{Field: "payload.x", Operator: OpEquals, Value: 1},
	})

	// Invalid mode → keep = true regardless of match
	out, err := fp.Process(context.Background(), createEvent(map[string]interface{}{"x": 1}))
	if err != nil || out == nil {
		t.Error("Invalid mode should default to allowing events")
	}
}

// ============================================================================
// getFieldValue — Nested Payload with non-map intermediate
// ============================================================================

func TestGetFieldValue_NestedNonMap(t *testing.T) {
	evt := createEvent(map[string]interface{}{
		"level1": "string-not-map",
	})

	// Try to access payload.level1.level2 where level1 is a string
	val, exists := getFieldValue(evt, "payload.level1.level2")
	if exists {
		t.Errorf("Expected not-exists for nested non-map, got val=%v", val)
	}
}

// ============================================================================
// Filter — field not found returns false for non-existence operators
// ============================================================================

func TestFilterProcessor_FieldNotFound(t *testing.T) {
	fp, _ := NewFilterProcessor("f", FilterModeInclude, []FilterRule{
		{Field: "payload.missing", Operator: OpEquals, Value: "x"},
	})

	_, err := fp.Process(context.Background(), createEvent(map[string]interface{}{}))
	if err != ErrFilteredOut {
		t.Error("Missing field with Equals should not match → filtered out in include mode")
	}
}

// ============================================================================
// toFloat64 edge cases
// ============================================================================

func TestToFloat64_Types(t *testing.T) {
	if toFloat64(int64(42)) != 42.0 {
		t.Error("int64 conversion failed")
	}
	if toFloat64(float32(3.14)) == 0 {
		t.Error("float32 conversion failed")
	}
	if toFloat64("not-a-number") != 0 {
		t.Error("string should return 0")
	}
}

// ============================================================================
// Filter — Suffix with non-string value
// ============================================================================

func TestFilterProcessor_SuffixNonString(t *testing.T) {
	fp, _ := NewFilterProcessor("f", FilterModeInclude, []FilterRule{
		{Field: "payload.s", Operator: OpSuffix, Value: 123},
	})

	_, err := fp.Process(context.Background(), createEvent(map[string]interface{}{"s": "hello"}))
	if err != ErrFilteredOut {
		t.Error("Suffix with non-string value should not match")
	}
}
