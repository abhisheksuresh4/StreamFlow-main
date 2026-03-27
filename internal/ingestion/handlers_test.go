package ingestion

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
)

func TestHandleEvent_Success(t *testing.T) {
	// Setup
	cfg := &config.ServerConfig{
		Port:           8080,
		ReadTimeout:    10,
		WriteTimeout:   10,
		MaxRequestSize: 1048576,
	}
	eventChan := make(chan *models.Event, 10)
	server := NewServer(cfg, eventChan)

	// Create test event
	event := map[string]interface{}{
		"type":      "test.event",
		"stream_id": "test-stream",
		"payload": map[string]interface{}{
			"message": "Hello World",
		},
	}

	body, _ := json.Marshal(event)
	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	rr := httptest.NewRecorder()

	// Execute
	server.handleEvent(rr, req)

	// Assert
	if rr.Code != http.StatusAccepted {
		t.Errorf("Expected status %d, got %d", http.StatusAccepted, rr.Code)
	}

	// Check response
	var response map[string]string
	json.NewDecoder(rr.Body).Decode(&response)

	if response["status"] != "accepted" {
		t.Errorf("Expected status 'accepted', got '%s'", response["status"])
	}

	if response["id"] == "" {
		t.Error("Expected event ID in response")
	}

	// Check event was sent to channel
	select {
	case receivedEvent := <-eventChan:
		if receivedEvent.Type != "test.event" {
			t.Errorf("Expected type 'test.event', got '%s'", receivedEvent.Type)
		}
		if receivedEvent.StreamID != "test-stream" {
			t.Errorf("Expected stream 'test-stream', got '%s'", receivedEvent.StreamID)
		}
		if receivedEvent.ID == "" {
			t.Error("Expected event ID to be set")
		}
	default:
		t.Error("Expected event in channel, got none")
	}
}

func TestHandleEvent_InvalidJSON(t *testing.T) {
	cfg := &config.ServerConfig{MaxRequestSize: 1048576}
	eventChan := make(chan *models.Event, 10)
	server := NewServer(cfg, eventChan)

	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader([]byte("invalid json")))
	req.Header.Set("Content-Type", "application/json")

	rr := httptest.NewRecorder()
	server.handleEvent(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("Expected status %d, got %d", http.StatusBadRequest, rr.Code)
	}
}

func TestHandleEvent_MissingType(t *testing.T) {
	cfg := &config.ServerConfig{MaxRequestSize: 1048576}
	eventChan := make(chan *models.Event, 10)
	server := NewServer(cfg, eventChan)

	event := map[string]interface{}{
		"stream_id": "test-stream",
		"payload": map[string]interface{}{
			"message": "Hello",
		},
	}

	body, _ := json.Marshal(event)
	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	rr := httptest.NewRecorder()
	server.handleEvent(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Errorf("Expected status %d, got %d", http.StatusBadRequest, rr.Code)
	}

	var response map[string]string
	json.NewDecoder(rr.Body).Decode(&response)

	if response["message"] != "event type is required" {
		t.Errorf("Expected 'event type is required', got '%s'", response["message"])
	}
}

func TestHandleEvent_MethodNotAllowed(t *testing.T) {
	cfg := &config.ServerConfig{MaxRequestSize: 1048576}
	eventChan := make(chan *models.Event, 10)
	server := NewServer(cfg, eventChan)

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	rr := httptest.NewRecorder()

	server.handleEvent(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Errorf("Expected status %d, got %d", http.StatusMethodNotAllowed, rr.Code)
	}
}

func TestHandleEvent_WrongContentType(t *testing.T) {
	cfg := &config.ServerConfig{MaxRequestSize: 1048576}
	eventChan := make(chan *models.Event, 10)
	server := NewServer(cfg, eventChan)

	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader([]byte("{}")))
	req.Header.Set("Content-Type", "text/plain")

	rr := httptest.NewRecorder()
	server.handleEvent(rr, req)

	if rr.Code != http.StatusUnsupportedMediaType {
		t.Errorf("Expected status %d, got %d", http.StatusUnsupportedMediaType, rr.Code)
	}
}

func TestHandleEvent_ChannelFull(t *testing.T) {
	cfg := &config.ServerConfig{MaxRequestSize: 1048576}
	// Create small channel
	eventChan := make(chan *models.Event, 1)
	server := NewServer(cfg, eventChan)

	// Fill the channel
	eventChan <- &models.Event{}

	event := map[string]interface{}{
		"type":      "test.event",
		"stream_id": "test-stream",
		"payload":   map[string]interface{}{"key": "value"},
	}

	body, _ := json.Marshal(event)
	req := httptest.NewRequest(http.MethodPost, "/events", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	rr := httptest.NewRecorder()
	server.handleEvent(rr, req)

	if rr.Code != http.StatusServiceUnavailable {
		t.Errorf("Expected status %d, got %d", http.StatusServiceUnavailable, rr.Code)
	}
}

func TestHandleHealth(t *testing.T) {
	cfg := &config.ServerConfig{}
	server := NewServer(cfg, nil)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	rr := httptest.NewRecorder()

	server.handleHealth(rr, req)

	if rr.Code != http.StatusOK {
		t.Errorf("Expected status %d, got %d", http.StatusOK, rr.Code)
	}

	var response map[string]interface{}
	json.NewDecoder(rr.Body).Decode(&response)

	if response["status"] != "healthy" {
		t.Errorf("Expected status 'healthy', got '%v'", response["status"])
	}
}