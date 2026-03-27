// internal/delivery/message.go
package delivery

import (
	"encoding/json"
	"fmt"
	"time"

	"streaming-platform-go/internal/models"
	"streaming-platform-go/pkg/utils"
)

// ============================================================================
// Phase 5: WebSocket Message Types
// ============================================================================

// MessageType constants for WebSocket protocol
const (
	MessageTypeEvent        = "event"
	MessageTypeSubscribe    = "subscribe"
	MessageTypeUnsubscribe  = "unsubscribe"
	MessageTypeSubscribed   = "subscribed"
	MessageTypeUnsubscribed = "unsubscribed"
	MessageTypePing         = "ping"
	MessageTypePong         = "pong"
	MessageTypeError        = "error"
	MessageTypeStats        = "stats"
	MessageTypeConnected    = "connected"
	MessageTypeDisconnected = "disconnected"
)

// Error codes for WebSocket error messages
const (
	ErrorCodeBadRequest   = 400
	ErrorCodeUnauthorized = 401
	ErrorCodeNotFound     = 404
	ErrorCodeTooMany      = 429
	ErrorCodeInternal     = 500
	ErrorCodeUnavailable  = 503
)

// ============================================================================
// Message Structs
// ============================================================================

// Message is the base WebSocket message wrapper
type Message struct {
	Type      string      `json:"type"`
	Payload   interface{} `json:"payload,omitempty"`
	Timestamp time.Time   `json:"timestamp"`
	ID        string      `json:"id"`
}

// EventMessage wraps an event for delivery
type EventMessage struct {
	StreamID  string                 `json:"stream_id"`
	EventID   string                 `json:"event_id"`
	EventType string                 `json:"event_type"`
	Data      map[string]interface{} `json:"data"`
	Timestamp time.Time              `json:"timestamp"`
}

// SubscribeRequest is a client request to subscribe to streams
type SubscribeRequest struct {
	Streams []string `json:"streams"`
}

// UnsubscribeRequest is a client request to unsubscribe from streams
type UnsubscribeRequest struct {
	Streams []string `json:"streams"`
}

// SubscriptionResponse confirms a subscribe/unsubscribe action
type SubscriptionResponse struct {
	Streams []string `json:"streams"`
	Action  string   `json:"action"`
}

// ErrorMessage represents an error notification
type ErrorMessage struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// StatsMessage contains statistics broadcast
type StatsMessage struct {
	Streams     map[string]interface{} `json:"streams,omitempty"`
	TotalEvents int64                  `json:"total_events"`
	Consumers   int                    `json:"consumers"`
}

// ConnectedMessage is the welcome message sent on connection
type ConnectedMessage struct {
	ConsumerID    string   `json:"consumer_id"`
	Message       string   `json:"message"`
	Subscriptions []string `json:"subscriptions"`
}

// ============================================================================
// Message Constructors
// ============================================================================

// NewEventMessage creates an event delivery message
func NewEventMessage(event *models.Event) *Message {
	return &Message{
		Type: MessageTypeEvent,
		Payload: EventMessage{
			StreamID:  event.StreamID,
			EventID:   event.ID,
			EventType: event.Type,
			Data:      event.Payload,
			Timestamp: event.Timestamp,
		},
		Timestamp: time.Now(),
		ID:        utils.GenerateID("msg"),
	}
}

// NewSubscribedMessage creates a subscribed confirmation message
func NewSubscribedMessage(streams []string) *Message {
	return &Message{
		Type: MessageTypeSubscribed,
		Payload: SubscriptionResponse{
			Streams: streams,
			Action:  "subscribed",
		},
		Timestamp: time.Now(),
		ID:        utils.GenerateID("msg"),
	}
}

// NewUnsubscribedMessage creates an unsubscribed confirmation message
func NewUnsubscribedMessage(streams []string) *Message {
	return &Message{
		Type: MessageTypeUnsubscribed,
		Payload: SubscriptionResponse{
			Streams: streams,
			Action:  "unsubscribed",
		},
		Timestamp: time.Now(),
		ID:        utils.GenerateID("msg"),
	}
}

// NewErrorMessage creates an error notification message
func NewErrorMessage(code int, msg string) *Message {
	return &Message{
		Type: MessageTypeError,
		Payload: ErrorMessage{
			Code:    code,
			Message: msg,
		},
		Timestamp: time.Now(),
		ID:        utils.GenerateID("msg"),
	}
}

// NewStatsMessage creates a stats broadcast message
func NewStatsMessage(stats interface{}) *Message {
	return &Message{
		Type:      MessageTypeStats,
		Payload:   stats,
		Timestamp: time.Now(),
		ID:        utils.GenerateID("msg"),
	}
}

// NewConnectedMessage creates the welcome message
func NewConnectedMessage(consumerID string, subs []string) *Message {
	return &Message{
		Type: MessageTypeConnected,
		Payload: ConnectedMessage{
			ConsumerID:    consumerID,
			Message:       "Connected to streaming platform",
			Subscriptions: subs,
		},
		Timestamp: time.Now(),
		ID:        utils.GenerateID("msg"),
	}
}

// NewPongMessage creates a pong response message
func NewPongMessage() *Message {
	return &Message{
		Type:      MessageTypePong,
		Timestamp: time.Now(),
		ID:        utils.GenerateID("msg"),
	}
}

// ============================================================================
// Message Parsing and Serialization
// ============================================================================

// ParseClientMessage parses an incoming WebSocket message from a client
func ParseClientMessage(data []byte) (*Message, error) {
	var msg Message
	if err := json.Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("%w: %v", models.ErrInvalidMessage, err)
	}

	switch msg.Type {
	case MessageTypeSubscribe:
		// Re-parse payload into SubscribeRequest
		if msg.Payload != nil {
			payloadBytes, err := json.Marshal(msg.Payload)
			if err != nil {
				return nil, fmt.Errorf("%w: failed to marshal payload", models.ErrInvalidMessage)
			}
			var req SubscribeRequest
			if err := json.Unmarshal(payloadBytes, &req); err != nil {
				return nil, fmt.Errorf("%w: invalid subscribe payload", models.ErrInvalidMessage)
			}
			msg.Payload = req
		}
	case MessageTypeUnsubscribe:
		// Re-parse payload into UnsubscribeRequest
		if msg.Payload != nil {
			payloadBytes, err := json.Marshal(msg.Payload)
			if err != nil {
				return nil, fmt.Errorf("%w: failed to marshal payload", models.ErrInvalidMessage)
			}
			var req UnsubscribeRequest
			if err := json.Unmarshal(payloadBytes, &req); err != nil {
				return nil, fmt.Errorf("%w: invalid unsubscribe payload", models.ErrInvalidMessage)
			}
			msg.Payload = req
		}
	case MessageTypePing:
		// No payload needed
	default:
		return nil, fmt.Errorf("%w: %s", models.ErrInvalidMessageType, msg.Type)
	}

	return &msg, nil
}

// Serialize converts a message to JSON bytes
func Serialize(msg *Message) ([]byte, error) {
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("failed to serialize message: %w", err)
	}
	return data, nil
}

// Validate checks if a message is structurally valid
func Validate(msg *Message) error {
	if msg == nil {
		return fmt.Errorf("message cannot be nil")
	}
	if msg.Type == "" {
		return fmt.Errorf("message type is required")
	}
	if msg.ID == "" {
		return fmt.Errorf("message ID is required")
	}

	// Validate known message types
	validTypes := map[string]bool{
		MessageTypeEvent:        true,
		MessageTypeSubscribe:    true,
		MessageTypeUnsubscribe:  true,
		MessageTypeSubscribed:   true,
		MessageTypeUnsubscribed: true,
		MessageTypePing:         true,
		MessageTypePong:         true,
		MessageTypeError:        true,
		MessageTypeStats:        true,
		MessageTypeConnected:    true,
		MessageTypeDisconnected: true,
	}
	if !validTypes[msg.Type] {
		return fmt.Errorf("%w: %s", models.ErrInvalidMessageType, msg.Type)
	}

	return nil
}
