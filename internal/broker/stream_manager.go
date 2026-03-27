// internal/broker/stream_manager.go
package broker

import (
	"sync"

	"github.com/rs/zerolog/log"
	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
)

// StreamManager manages a thread-safe registry of streams
type StreamManager struct {
	streams    map[string]*models.Stream
	mu         sync.RWMutex
	bufferSize int
	maxStreams int
}

// NewStreamManager creates a new stream manager
func NewStreamManager(cfg *config.BrokerConfig) *StreamManager {
	return &StreamManager{
		streams:    make(map[string]*models.Stream),
		bufferSize: cfg.BufferSize,
		maxStreams: cfg.MaxStreams,
	}
}

// CreateStream creates a new stream with the given ID
// Returns the stream if it already exists (idempotent)
func (sm *StreamManager) CreateStream(streamID string) (*models.Stream, error) {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	// Check if stream already exists
	if stream, exists := sm.streams[streamID]; exists {
		return stream, nil
	}

	// Check max streams limit
	if sm.maxStreams > 0 && len(sm.streams) >= sm.maxStreams {
		return nil, models.ErrMaxStreamsReached
	}

	// Create new stream
	stream := models.NewStream(streamID, sm.bufferSize)
	sm.streams[streamID] = stream

	log.Info().
		Str("stream_id", streamID).
		Int("buffer_size", sm.bufferSize).
		Int("total_streams", len(sm.streams)).
		Msg("Stream created")

	return stream, nil
}

// GetStream retrieves a stream by ID
func (sm *StreamManager) GetStream(streamID string) (*models.Stream, error) {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	stream, exists := sm.streams[streamID]
	if !exists {
		return nil, models.ErrStreamNotFound
	}

	return stream, nil
}

// GetOrCreateStream gets an existing stream or creates a new one
func (sm *StreamManager) GetOrCreateStream(streamID string) (*models.Stream, error) {
	// Fast path: try read lock first
	sm.mu.RLock()
	stream, exists := sm.streams[streamID]
	sm.mu.RUnlock()

	if exists {
		return stream, nil
	}

	// Slow path: create stream
	return sm.CreateStream(streamID)
}

// DeleteStream removes a stream and closes its channel
func (sm *StreamManager) DeleteStream(streamID string) error {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	stream, exists := sm.streams[streamID]
	if !exists {
		return models.ErrStreamNotFound
	}

	// Close the stream channel
	close(stream.Channel)
	delete(sm.streams, streamID)

	log.Info().
		Str("stream_id", streamID).
		Int64("total_events", stream.GetEventCount()).
		Int("remaining_streams", len(sm.streams)).
		Msg("Stream deleted")

	return nil
}

// StreamExists checks if a stream exists
func (sm *StreamManager) StreamExists(streamID string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	_, exists := sm.streams[streamID]
	return exists
}

// GetStreamCount returns the number of active streams
func (sm *StreamManager) GetStreamCount() int {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return len(sm.streams)
}

// GetAllStreams returns a slice of all active streams
func (sm *StreamManager) GetAllStreams() []*models.Stream {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	streams := make([]*models.Stream, 0, len(sm.streams))
	for _, stream := range sm.streams {
		streams = append(streams, stream)
	}
	return streams
}

// GetStreamIDs returns all stream IDs
func (sm *StreamManager) GetStreamIDs() []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	ids := make([]string, 0, len(sm.streams))
	for id := range sm.streams {
		ids = append(ids, id)
	}
	return ids
}

// CloseAllStreams closes all stream channels and clears the registry
func (sm *StreamManager) CloseAllStreams() {
	sm.mu.Lock()
	defer sm.mu.Unlock()

	for streamID, stream := range sm.streams {
		close(stream.Channel)
		log.Debug().
			Str("stream_id", streamID).
			Int64("events_processed", stream.GetEventCount()).
			Msg("Stream channel closed")
	}

	sm.streams = make(map[string]*models.Stream)
	log.Info().Msg("All streams closed")
}

// GetStats returns stream manager statistics
func (sm *StreamManager) GetStats() map[string]interface{} {
	sm.mu.RLock()
	defer sm.mu.RUnlock()

	streamStats := make([]map[string]interface{}, 0, len(sm.streams))
	for _, stream := range sm.streams {
		streamStats = append(streamStats, map[string]interface{}{
			"id":                 stream.ID,
			"event_count":        stream.GetEventCount(),
			"buffer_length":      stream.BufferLength(),
			"buffer_utilization": stream.BufferUtilization(),
		})
	}

	return map[string]interface{}{
		"stream_count": len(sm.streams),
		"buffer_size":  sm.bufferSize,
		"max_streams":  sm.maxStreams,
		"streams":      streamStats,
	}
}