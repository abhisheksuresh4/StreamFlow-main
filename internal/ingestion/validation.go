package ingestion

import (
	"errors"
	"fmt"

	"streaming-platform-go/internal/models"

	"github.com/rs/zerolog/log"
)

var (
	ErrMissingType     = errors.New("event type is required")
	ErrMissingStreamID = errors.New("stream_id is required")
	ErrInvalidType     = errors.New("event type must be alphanumeric with dots/hyphens")
	ErrInvalidStreamID = errors.New("stream_id must be alphanumeric with dots/hyphens/underscores")
	ErrEmptyPayload    = errors.New("payload cannot be empty")
)

// ValidateEvent checks if event has all required fields
func ValidateEvent(event *models.Event) error {
	// Check required fields
	if event.Type == "" {
		return ErrMissingType
	}

	if event.StreamID == "" {
		return ErrMissingStreamID
	}

	// Validate type format (alphanumeric + dots + hyphens)
	if !isValidIdentifier(event.Type) {
		return ErrInvalidType
	}

	// Validate stream ID format
	if !isValidStreamID(event.StreamID) {
		return ErrInvalidStreamID
	}

	// Check payload exists
	if len(event.Payload) == 0 {
		return ErrEmptyPayload
	}

	// Check payload size (prevent extremely large payloads)
	if len(event.Payload) > 50 {
		return fmt.Errorf("payload has too many fields (max 50)")
	}

	return nil
}

// isValidIdentifier checks if string is valid event type
// Format: alphanumeric with dots and hyphens (e.g., "user.signup", "order-created")
func isValidIdentifier(s string) bool {
	if len(s) == 0 || len(s) > 100 {
		return false
	}
	// LAB 2: Control Flow - For Loop with Range
	log.Debug().
		Str("lab", "LAB-2: Control Flow - For Loop").
		Str("input_string", s).
		Int("string_length", len(s)).
		Msg("Demonstrating for-range loop over string runes")
	for _, ch := range s {
		if !((ch >= 'a' && ch <= 'z') ||
			(ch >= 'A' && ch <= 'Z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '.' || ch == '-' || ch == '_') {
			return false
		}
	}

	return true
}

// isValidStreamID checks if stream ID is valid
func isValidStreamID(s string) bool {
	if len(s) == 0 || len(s) > 100 {
		return false
	}

	// Same rules as identifier
	return isValidIdentifier(s)
}