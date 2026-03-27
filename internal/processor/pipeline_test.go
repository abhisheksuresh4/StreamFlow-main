package processor

import (
	"context"
	"testing"
)

// ============================================================================
// Pipeline — Filter Short-Circuit and Empty Pipeline
// ============================================================================

func TestPipeline_FilterShortCircuit(t *testing.T) {
	// Filter that drops everything, followed by a transform that should never run
	filter, _ := NewFilterProcessor("drop_all", FilterModeInclude, []FilterRule{
		{Field: "payload.nonexistent", Operator: OpEquals, Value: "x"}, // never matches
	})
	transform := NewTransformProcessor("should_not_run", []TransformRule{
		{Type: TransformSet, Field: "touched", Value: true},
	})

	pipe := NewPipeline(filter, transform)
	evt := createEvent(map[string]interface{}{"data": "hello"})

	_, err := pipe.Process(context.Background(), evt)
	if err != ErrFilteredOut {
		t.Errorf("Expected ErrFilteredOut, got %v", err)
	}
}

func TestPipeline_EmptyPipeline(t *testing.T) {
	pipe := NewPipeline()
	evt := createEvent(map[string]interface{}{"x": 1})

	out, err := pipe.Process(context.Background(), evt)
	if err != nil {
		t.Errorf("Empty pipeline should pass through, got err=%v", err)
	}
	if out != evt {
		t.Error("Empty pipeline should return same event")
	}
}

func TestPipeline_DisabledProcessorSkipped(t *testing.T) {
	// Create a transform processor that is disabled — should be skipped
	tp := NewTransformProcessor("disabled_transform", []TransformRule{
		{Type: TransformSet, Field: "should_not_exist", Value: true},
	})
	tp.Disable()

	pipe := NewPipeline(tp)
	evt := createEvent(map[string]interface{}{"original": true})

	out, err := pipe.Process(context.Background(), evt)
	if err != nil {
		t.Errorf("Pipeline with only disabled processor should pass through, got err=%v", err)
	}
	if _, ok := out.Payload["should_not_exist"]; ok {
		t.Error("Disabled processor should not modify event")
	}
}

func TestPipeline_FullChain(t *testing.T) {
	// Filter (include events with type == "test") → Transform (uppercase "name") → Enricher (add timestamp)
	filter, _ := NewFilterProcessor("f", FilterModeInclude, []FilterRule{
		{Field: "type", Operator: OpEquals, Value: "test"},
	})
	transform := NewTransformProcessor("t", []TransformRule{
		{Type: TransformUppercase, Field: "name"},
	})
	enricher := NewEnricherProcessor("e", []EnrichRule{
		{Type: EnrichAddTimestamp, Field: "processed_at"},
	})

	pipe := NewPipeline(filter, transform, enricher)
	evt := createEvent(map[string]interface{}{"name": "alice"})

	out, err := pipe.Process(context.Background(), evt)
	if err != nil {
		t.Fatalf("Full chain failed: %v", err)
	}

	if out.Payload["name"] != "ALICE" {
		t.Error("Transform did not uppercase name")
	}
	if _, ok := out.Payload["processed_at"]; !ok {
		t.Error("Enricher did not add timestamp")
	}
}
