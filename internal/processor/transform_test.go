package processor

import (
	"context"
	"testing"
)

// ============================================================================
// TransformProcessor — Accessor Methods
// ============================================================================

func TestTransformProcessor_Name(t *testing.T) {
	tp := NewTransformProcessor("my_transform", nil)
	if tp.Name() != "my_transform" {
		t.Error("Name mismatch")
	}
}

func TestTransformProcessor_EnableDisable(t *testing.T) {
	tp := NewTransformProcessor("t", nil)

	if !tp.IsEnabled() {
		t.Error("Should be enabled by default")
	}

	tp.Disable()
	if tp.IsEnabled() {
		t.Error("Should be disabled after Disable()")
	}

	// When disabled, Process should pass event through unchanged
	evt := createEvent(map[string]interface{}{"a": 1})
	out, err := tp.Process(context.Background(), evt)
	if err != nil || out == nil {
		t.Errorf("Disabled transform should pass through, got err=%v", err)
	}

	tp.Enable()
	if !tp.IsEnabled() {
		t.Error("Should be enabled after Enable()")
	}
}

func TestTransformProcessor_GetStats(t *testing.T) {
	tp := NewTransformProcessor("t", []TransformRule{
		{Type: TransformSet, Field: "x", Value: 1},
	})

	tp.Process(context.Background(), createEvent(map[string]interface{}{}))

	stats := tp.GetStats()
	if stats.ProcessedCount != 1 {
		t.Errorf("Expected 1 processed, got %d", stats.ProcessedCount)
	}
	if stats.LastProcessed == "" {
		t.Error("LastProcessed should be set")
	}
}

func TestTransformProcessor_NilEvent(t *testing.T) {
	tp := NewTransformProcessor("t", nil)
	_, err := tp.Process(context.Background(), nil)
	if err != ErrNilEvent {
		t.Errorf("Expected ErrNilEvent, got %v", err)
	}
}
