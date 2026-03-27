// internal/delivery/message_test.go
package delivery

import (
	"encoding/json"
	"testing"
	"time"

	"streaming-platform-go/internal/models"
)

func TestNewEventMessage(t *testing.T) {
	event := &models.Event{
		ID:        "evt_123",
		Type:      "user.signup",
		StreamID:  "users",
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"user_id": "123"},
	}

	msg := NewEventMessage(event)

	if msg.Type != MessageTypeEvent {
		t.Errorf("expected type %s, got %s", MessageTypeEvent, msg.Type)
	}
	if msg.ID == "" {
		t.Error("message ID should not be empty")
	}
	if msg.Payload == nil {
		t.Error("payload should not be nil")
	}

	payload, ok := msg.Payload.(EventMessage)
	if !ok {
		t.Fatal("payload should be EventMessage")
	}
	if payload.StreamID != "users" {
		t.Errorf("expected stream_id 'users', got '%s'", payload.StreamID)
	}
	if payload.EventID != "evt_123" {
		t.Errorf("expected event_id 'evt_123', got '%s'", payload.EventID)
	}
}

func TestNewSubscribedMessage(t *testing.T) {
	streams := []string{"users", "orders"}
	msg := NewSubscribedMessage(streams)

	if msg.Type != MessageTypeSubscribed {
		t.Errorf("expected type %s, got %s", MessageTypeSubscribed, msg.Type)
	}

	payload, ok := msg.Payload.(SubscriptionResponse)
	if !ok {
		t.Fatal("payload should be SubscriptionResponse")
	}
	if payload.Action != "subscribed" {
		t.Errorf("expected action 'subscribed', got '%s'", payload.Action)
	}
	if len(payload.Streams) != 2 {
		t.Errorf("expected 2 streams, got %d", len(payload.Streams))
	}
}

func TestNewUnsubscribedMessage(t *testing.T) {
	streams := []string{"users"}
	msg := NewUnsubscribedMessage(streams)

	if msg.Type != MessageTypeUnsubscribed {
		t.Errorf("expected type %s, got %s", MessageTypeUnsubscribed, msg.Type)
	}

	payload, ok := msg.Payload.(SubscriptionResponse)
	if !ok {
		t.Fatal("payload should be SubscriptionResponse")
	}
	if payload.Action != "unsubscribed" {
		t.Errorf("expected action 'unsubscribed', got '%s'", payload.Action)
	}
}

func TestNewErrorMessage(t *testing.T) {
	msg := NewErrorMessage(ErrorCodeBadRequest, "invalid request")

	if msg.Type != MessageTypeError {
		t.Errorf("expected type %s, got %s", MessageTypeError, msg.Type)
	}

	payload, ok := msg.Payload.(ErrorMessage)
	if !ok {
		t.Fatal("payload should be ErrorMessage")
	}
	if payload.Code != 400 {
		t.Errorf("expected code 400, got %d", payload.Code)
	}
	if payload.Message != "invalid request" {
		t.Errorf("expected message 'invalid request', got '%s'", payload.Message)
	}
}

func TestNewConnectedMessage(t *testing.T) {
	msg := NewConnectedMessage("consumer_123", []string{"users"})

	if msg.Type != MessageTypeConnected {
		t.Errorf("expected type %s, got %s", MessageTypeConnected, msg.Type)
	}

	payload, ok := msg.Payload.(ConnectedMessage)
	if !ok {
		t.Fatal("payload should be ConnectedMessage")
	}
	if payload.ConsumerID != "consumer_123" {
		t.Errorf("expected consumer_id 'consumer_123', got '%s'", payload.ConsumerID)
	}
	if len(payload.Subscriptions) != 1 {
		t.Errorf("expected 1 subscription, got %d", len(payload.Subscriptions))
	}
}

func TestNewPongMessage(t *testing.T) {
	msg := NewPongMessage()

	if msg.Type != MessageTypePong {
		t.Errorf("expected type %s, got %s", MessageTypePong, msg.Type)
	}
	if msg.ID == "" {
		t.Error("message ID should not be empty")
	}
}

func TestParseClientMessage_Subscribe(t *testing.T) {
	data := []byte(`{"type":"subscribe","payload":{"streams":["users","orders"]}}`)

	msg, err := ParseClientMessage(data)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Type != MessageTypeSubscribe {
		t.Errorf("expected type %s, got %s", MessageTypeSubscribe, msg.Type)
	}

	req, ok := msg.Payload.(SubscribeRequest)
	if !ok {
		t.Fatal("payload should be SubscribeRequest")
	}
	if len(req.Streams) != 2 {
		t.Errorf("expected 2 streams, got %d", len(req.Streams))
	}
}

func TestParseClientMessage_Unsubscribe(t *testing.T) {
	data := []byte(`{"type":"unsubscribe","payload":{"streams":["users"]}}`)

	msg, err := ParseClientMessage(data)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Type != MessageTypeUnsubscribe {
		t.Errorf("expected type %s, got %s", MessageTypeUnsubscribe, msg.Type)
	}

	req, ok := msg.Payload.(UnsubscribeRequest)
	if !ok {
		t.Fatal("payload should be UnsubscribeRequest")
	}
	if len(req.Streams) != 1 {
		t.Errorf("expected 1 stream, got %d", len(req.Streams))
	}
}

func TestParseClientMessage_Ping(t *testing.T) {
	data := []byte(`{"type":"ping"}`)

	msg, err := ParseClientMessage(data)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if msg.Type != MessageTypePing {
		t.Errorf("expected type %s, got %s", MessageTypePing, msg.Type)
	}
}

func TestParseClientMessage_Invalid(t *testing.T) {
	data := []byte(`{invalid json}`)

	_, err := ParseClientMessage(data)
	if err == nil {
		t.Error("expected error for invalid JSON")
	}
}

func TestParseClientMessage_UnknownType(t *testing.T) {
	data := []byte(`{"type":"unknown_type"}`)

	_, err := ParseClientMessage(data)
	if err == nil {
		t.Error("expected error for unknown message type")
	}
}

func TestSerialize(t *testing.T) {
	msg := NewPongMessage()

	data, err := Serialize(msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(data) == 0 {
		t.Error("serialized data should not be empty")
	}

	// Verify it's valid JSON
	var parsed map[string]interface{}
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("serialized data should be valid JSON: %v", err)
	}
	if parsed["type"] != MessageTypePong {
		t.Errorf("expected type %s in serialized data", MessageTypePong)
	}
}

func TestValidate(t *testing.T) {
	// Valid message
	msg := NewPongMessage()
	if err := Validate(msg); err != nil {
		t.Errorf("valid message should not return error: %v", err)
	}

	// Nil message
	if err := Validate(nil); err == nil {
		t.Error("nil message should return error")
	}

	// Empty type
	invalidMsg := &Message{ID: "test"}
	if err := Validate(invalidMsg); err == nil {
		t.Error("message with empty type should return error")
	}

	// Empty ID
	invalidMsg2 := &Message{Type: MessageTypePong}
	if err := Validate(invalidMsg2); err == nil {
		t.Error("message with empty ID should return error")
	}

	// Invalid type
	invalidMsg3 := &Message{Type: "invalid_type", ID: "test"}
	if err := Validate(invalidMsg3); err == nil {
		t.Error("message with invalid type should return error")
	}
}
