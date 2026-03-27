package models

import (
	"testing"
	"time"
)

func TestEvent_Validate(t *testing.T) {
	tests := []struct {
		name    string
		event   Event
		wantErr error
	}{
		{
			name: "valid event",
			event: Event{
				Type:     "test.event",
				StreamID: "test-stream",
				Payload:  map[string]interface{}{"key": "value"},
			},
			wantErr: nil,
		},
		{
			name: "missing type",
			event: Event{
				StreamID: "test-stream",
				Payload:  map[string]interface{}{"key": "value"},
			},
			wantErr: ErrMissingEventType,
		},
		{
			name: "missing stream ID",
			event: Event{
				Type:    "test.event",
				Payload: map[string]interface{}{"key": "value"},
			},
			wantErr: ErrMissingStreamID,
		},
		{
			name: "empty payload",
			event: Event{
				Type:     "test.event",
				StreamID: "test-stream",
				Payload:  map[string]interface{}{},
			},
			wantErr: ErrEmptyPayload,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.event.Validate()
			if err != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

func TestEvent_Clone(t *testing.T) {
	original := &Event{
		ID:        "123",
		Type:      "test.event",
		StreamID:  "test-stream",
		Timestamp: time.Now(),
		Payload: map[string]interface{}{
			"key": "value",
		},
		Metadata: EventMetadata{
			RequestID: "req-123",
			Source:    "test",
			Tags:      map[string]string{"env": "test"},
		},
	}

	clone := original.Clone()

	// Verify values are equal
	if clone.ID != original.ID {
		t.Errorf("Clone ID mismatch")
	}

	// Verify it's a different object
	if &clone.Payload == &original.Payload {
		t.Errorf("Clone should be a different object")
	}

	// Modify clone and verify original unchanged
	clone.Payload["key"] = "modified"
	if original.Payload["key"] == "modified" {
		t.Errorf("Modifying clone affected original")
	}
}