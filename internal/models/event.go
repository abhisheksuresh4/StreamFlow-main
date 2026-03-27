package models

import (
	//"errors"
	"time"

	"github.com/rs/zerolog/log"
)

// Event represents a single data event in the streaming system
type Event struct {
	ID        string                 `json:"id"`
	Type      string                 `json:"type"`
	StreamID  string                 `json:"stream_id"`
	Timestamp time.Time              `json:"timestamp"`
	Payload   map[string]interface{} `json:"payload"`
	Metadata  EventMetadata          `json:"metadata,omitempty"`
}

// EventMetadata contains additional context about the event
type EventMetadata struct {
	RequestID string            `json:"request_id,omitempty"`
	Source    string            `json:"source,omitempty"`
	Tags      map[string]string `json:"tags,omitempty"`
}

// Validate checks if the event has all required fields
func (e *Event) Validate() error {
	// LAB 1: Variables, Values, and Types
	log.Debug().
		Str("lab", "LAB-1: Variables & Types").
		Str("event_id", e.ID).            // string type
		Str("event_type", e.Type).        // string type
		Str("stream_id", e.StreamID).     // string type
		Time("timestamp", e.Timestamp).   // time.Time type
		Interface("payload", e.Payload).  // map[string]interface{} type
		Msg("Demonstrating different variable types in Event struct")
	if e.Type == "" {
		return ErrMissingEventType
	}
	if e.StreamID == "" {
		return ErrMissingStreamID
	}
	if len(e.Payload) == 0 {
		return ErrEmptyPayload
	}
	return nil
}

// Clone creates a deep copy of the event
func (e *Event) Clone() *Event {
	clone := &Event{
		ID:        e.ID,
		Type:      e.Type,
		StreamID:  e.StreamID,
		Timestamp: e.Timestamp,
		Payload:   make(map[string]interface{}),
		Metadata: EventMetadata{
			RequestID: e.Metadata.RequestID,
			Source:    e.Metadata.Source,
			Tags:      make(map[string]string),
		},
	}

	// Deep copy payload
	for k, v := range e.Payload {
		clone.Payload[k] = v
	}

	// Deep copy tags
	for k, v := range e.Metadata.Tags {
		clone.Metadata.Tags[k] = v
	}

	return clone
}