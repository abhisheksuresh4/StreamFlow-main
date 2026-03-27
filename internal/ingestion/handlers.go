package ingestion

import (
	"encoding/json"
	"io"
	"net/http"
	"sync/atomic"
	"time"

	"streaming-platform-go/internal/models"

	"github.com/google/uuid"
	"github.com/rs/zerolog/log"
)

// handleEvent processes POST /events requests
func (s *Server) handleEvent(w http.ResponseWriter, r *http.Request) {
	// Only accept POST
	if r.Method != http.MethodPost {
		atomic.AddInt64(&s.eventsRejected, 1)
		respondError(w, http.StatusMethodNotAllowed, "Method not allowed")
		return
	}

	// Check content type
	if r.Header.Get("Content-Type") != "application/json" {
		// LAB 2: Control Flow - If Statement
		log.Debug().
			Str("lab", "LAB-2: Control Flow - If-Else Chain").
			Str("content_type", r.Header.Get("Content-Type")).
			Msg("Demonstrating if-else for content type validation")
		respondError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		atomic.AddInt64(&s.eventsRejected, 1)
		return
	}

	// Check content length
	if r.ContentLength > s.config.MaxRequestSize {
		atomic.AddInt64(&s.eventsRejected, 1)
		respondError(w, http.StatusRequestEntityTooLarge, "Request body too large")
		return
	}

	// Parse request body with size limit
	var event models.Event
	decoder := json.NewDecoder(io.LimitReader(r.Body, s.config.MaxRequestSize))

	if err := decoder.Decode(&event); err != nil {
		log.Warn().Err(err).Msg("Failed to decode request")
		atomic.AddInt64(&s.eventsRejected, 1)
		respondError(w, http.StatusBadRequest, "Invalid JSON format")
		return
	}

	// Set server-side fields
	event.ID = uuid.New().String()
	event.Timestamp = time.Now()

	// Set request metadata
	if event.Metadata.RequestID == "" {
		event.Metadata.RequestID = r.Header.Get("X-Request-ID")
		if event.Metadata.RequestID == "" {
			event.Metadata.RequestID = uuid.New().String()
		}
	}

	// Validate event
	if err := ValidateEvent(&event); err != nil {
		log.Warn().Err(err).Str("stream", event.StreamID).Msg("Event validation failed")
		atomic.AddInt64(&s.eventsRejected, 1)
		respondError(w, http.StatusBadRequest, err.Error())
		return
	}

	// Send to internal pipeline (non-blocking)
	select {
	case s.eventChan <- &event:
		atomic.AddInt64(&s.eventsAccepted, 1)
		log.Info().
			Str("event_id", event.ID).
			Str("stream_id", event.StreamID).
			Str("type", event.Type).
			Str("request_id", event.Metadata.RequestID).
			Msg("Event accepted")

		respondSuccess(w, http.StatusAccepted, map[string]string{
			"id":         event.ID,
			"status":     "accepted",
			"request_id": event.Metadata.RequestID,
		})

	default:
		atomic.AddInt64(&s.eventsRejected, 1)
		log.Warn().Msg("Event pipeline full, rejecting request")
		respondError(w, http.StatusServiceUnavailable, "System overloaded, try again later")
	}
}

// handleHealth returns server health status
func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	respondSuccess(w, http.StatusOK, map[string]interface{}{
		"status":    "healthy",
		"timestamp": time.Now().Unix(),
		"version":   "1.0.0",
	})
}

// handleNotFound returns 404 for unknown routes
func (s *Server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	respondError(w, http.StatusNotFound, "Route not found")
}

// respondSuccess writes JSON success response
func respondSuccess(w http.ResponseWriter, statusCode int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Error().Err(err).Msg("Failed to encode response")
	}
}

// respondError writes JSON error response
func respondError(w http.ResponseWriter, statusCode int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	response := map[string]string{
		"error":   http.StatusText(statusCode),
		"message": message,
	}
	if err := json.NewEncoder(w).Encode(response); err != nil {
		log.Error().Err(err).Msg("Failed to encode error response")
	}
}
