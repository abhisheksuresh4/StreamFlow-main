package processor

import (
	"context"
	"testing"

	"streaming-platform-go/internal/models"
)

// ============================================================================
// EnricherProcessor — Accessor Methods
// ============================================================================

func TestEnricherProcessor_Name(t *testing.T) {
	ep := NewEnricherProcessor("my_enricher", nil)
	if ep.Name() != "my_enricher" {
		t.Error("Name mismatch")
	}
}

func TestEnricherProcessor_EnableDisable(t *testing.T) {
	ep := NewEnricherProcessor("e", nil)

	if !ep.IsEnabled() {
		t.Error("Should be enabled by default")
	}

	ep.Disable()
	if ep.IsEnabled() {
		t.Error("Should be disabled after Disable()")
	}

	// When disabled, Process should pass event through unchanged
	evt := createEvent(map[string]interface{}{"a": 1})
	out, err := ep.Process(context.Background(), evt)
	if err != nil || out == nil {
		t.Errorf("Disabled enricher should pass through, got err=%v", err)
	}

	ep.Enable()
	if !ep.IsEnabled() {
		t.Error("Should be enabled after Enable()")
	}
}

func TestEnricherProcessor_GetStats(t *testing.T) {
	ep := NewEnricherProcessor("e", []EnrichRule{
		{Type: EnrichAddTimestamp, Field: "ts"},
	})

	ep.Process(context.Background(), createEvent(map[string]interface{}{}))

	stats := ep.GetStats()
	if stats.ProcessedCount != 1 {
		t.Errorf("Expected 1 processed, got %d", stats.ProcessedCount)
	}
	if stats.LastProcessed == "" {
		t.Error("LastProcessed should be set")
	}
}

func TestEnricherProcessor_NilEvent(t *testing.T) {
	ep := NewEnricherProcessor("e", nil)
	_, err := ep.Process(context.Background(), nil)
	if err != ErrNilEvent {
		t.Errorf("Expected ErrNilEvent, got %v", err)
	}
}

// ============================================================================
// EnricherProcessor — Edge Cases
// ============================================================================

func TestEnricherProcessor_ServerIDEmptyField(t *testing.T) {
	// When Field is empty, should default to "server_id"
	ep := NewEnricherProcessor("e", []EnrichRule{
		{Type: EnrichAddServerID, Field: ""},
	})

	evt := createEvent(map[string]interface{}{})
	res, err := ep.Process(context.Background(), evt)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := res.Payload["server_id"]; !ok {
		t.Error("Expected server_id field to be set when Field is empty")
	}
}

func TestEnricherProcessor_MetadataNilTags(t *testing.T) {
	// When Metadata.Tags is nil, should initialize it
	ep := NewEnricherProcessor("e", []EnrichRule{
		{Type: EnrichAddMetadata, Field: "env", Value: "production"},
	})

	evt := &models.Event{
		ID:       "evt-1",
		Type:     "test",
		StreamID: "s1",
		Payload:  map[string]interface{}{},
		Metadata: models.EventMetadata{Tags: nil}, // Explicitly nil
	}

	res, err := ep.Process(context.Background(), evt)
	if err != nil {
		t.Fatal(err)
	}

	if res.Metadata.Tags["env"] != "production" {
		t.Error("Expected tags to be initialized and set")
	}
}

func TestEnricherProcessor_MetadataNonStringValue(t *testing.T) {
	// When Value is not a string for AddMetadata, nothing should be set
	ep := NewEnricherProcessor("e", []EnrichRule{
		{Type: EnrichAddMetadata, Field: "num", Value: 42},
	})

	evt := createEvent(map[string]interface{}{})
	res, err := ep.Process(context.Background(), evt)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := res.Metadata.Tags["num"]; ok {
		t.Error("Non-string value should not be stored in tags")
	}
}

func TestEnricherProcessor_CopyFieldMissing(t *testing.T) {
	// When source field doesn't exist, nothing should be copied
	ep := NewEnricherProcessor("e", []EnrichRule{
		{Type: EnrichCopyField, Field: "dest", Source: "nonexistent"},
	})

	evt := createEvent(map[string]interface{}{})
	res, err := ep.Process(context.Background(), evt)
	if err != nil {
		t.Fatal(err)
	}

	if _, ok := res.Payload["dest"]; ok {
		t.Error("Missing source should not create dest field")
	}
}
