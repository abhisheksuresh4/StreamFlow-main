package ingestion

import (
	"testing"

	"streaming-platform-go/internal/models"
)

func TestValidateEvent_Success(t *testing.T) {
	event := &models.Event{
		Type:     "user.signup",
		StreamID: "users",
		Payload:  map[string]interface{}{"key": "value"},
	}

	if err := ValidateEvent(event); err != nil {
		t.Errorf("Expected no error, got %v", err)
	}
}

func TestValidateEvent_MissingType(t *testing.T) {
	event := &models.Event{
		StreamID: "users",
		Payload:  map[string]interface{}{"key": "value"},
	}

	err := ValidateEvent(event)
	if err != ErrMissingType {
		t.Errorf("Expected ErrMissingType, got %v", err)
	}
}

func TestValidateEvent_MissingStreamID(t *testing.T) {
	event := &models.Event{
		Type:    "user.signup",
		Payload: map[string]interface{}{"key": "value"},
	}

	err := ValidateEvent(event)
	if err != ErrMissingStreamID {
		t.Errorf("Expected ErrMissingStreamID, got %v", err)
	}
}

func TestValidateEvent_EmptyPayload(t *testing.T) {
	event := &models.Event{
		Type:     "user.signup",
		StreamID: "users",
		Payload:  map[string]interface{}{},
	}

	err := ValidateEvent(event)
	if err != ErrEmptyPayload {
		t.Errorf("Expected ErrEmptyPayload, got %v", err)
	}
}

func TestValidateEvent_InvalidType(t *testing.T) {
	event := &models.Event{
		Type:     "invalid type!", // Contains space and exclamation
		StreamID: "users",
		Payload:  map[string]interface{}{"key": "value"},
	}

	err := ValidateEvent(event)
	if err != ErrInvalidType {
		t.Errorf("Expected ErrInvalidType, got %v", err)
	}
}

func TestIsValidIdentifier(t *testing.T) {
	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{"valid alphanumeric", "user123", true},
		{"valid with dots", "user.signup", true},
		{"valid with hyphens", "order-created", true},
		{"valid with underscores", "event_processed", true},
		{"valid mixed", "user.signup-v1_test", true},
		{"empty string", "", false},
		{"too long", string(make([]byte, 101)), false},
		{"with spaces", "user signup", false},
		{"with special chars", "user@signup", false},
		{"with slash", "user/signup", false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := isValidIdentifier(tt.input)
			if got != tt.want {
				t.Errorf("isValidIdentifier(%q) = %v, want %v", tt.input, got, tt.want)
			}
		})
	}
}