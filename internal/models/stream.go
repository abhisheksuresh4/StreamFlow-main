package models

import (
	"sync"
	"time"
)

// Stream represents a data stream with a buffered channel for events
type Stream struct {
	ID         string      `json:"id"`
	Channel    chan *Event `json:"-"`
	CreatedAt  time.Time   `json:"created_at"`
	EventCount int64       `json:"event_count"`
	mu         sync.Mutex  // Original: sync.Mutex (not RWMutex)
	
	// NEW FIELD (Phase 3): Track buffer size for utilization calculation
	BufferSize int `json:"buffer_size"`
}

// NewStream creates a new stream with the specified buffer size
func NewStream(id string, bufferSize int) *Stream {
	return &Stream{
		ID:         id,
		Channel:    make(chan *Event, bufferSize),
		CreatedAt:  time.Now(),
		EventCount: 0,
		BufferSize: bufferSize,
	}
}
// Send sends an event to the stream (non-blocking)
func (s *Stream) Send(event *Event, timeout time.Duration) error {
	select {
	case s.Channel <- event:
		s.mu.Lock()
		s.EventCount++
		s.mu.Unlock()
		return nil
	case <-time.After(timeout):
		return ErrStreamTimeout
	}
}

// Close safely closes the stream channel
func (s *Stream) Close() {
	close(s.Channel)
}

func (s *Stream) IncrementCount() {
	s.mu.Lock()
	s.EventCount++
	s.mu.Unlock()
}

// GetEventCount returns the total number of events processed
func (s *Stream) GetEventCount() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.EventCount
}

// BufferUtilization returns the percentage of buffer used (0.0 to 1.0)
// Original: "Monitors buffer utilization percentage"
func (s *Stream) BufferUtilization() float64 {
	if s.BufferSize == 0 {
		return 0
	}
	return float64(len(s.Channel)) / float64(s.BufferSize)
}
// ============================================================================
// NEW HELPER METHODS (Phase 3) - ADDED
// ============================================================================

// BufferLength returns the current number of events in the buffer
func (s *Stream) BufferLength() int {
	return len(s.Channel)
}

// IsFull returns true if the stream buffer is full
func (s *Stream) IsFull() bool {
	return len(s.Channel) >= s.BufferSize
}

// IsEmpty returns true if the stream buffer is empty
func (s *Stream) IsEmpty() bool {
	return len(s.Channel) == 0
}

// Stats returns stream statistics as a struct
func (s *Stream) Stats() StreamStats {
	s.mu.Lock()
	eventCount := s.EventCount
	s.mu.Unlock()

	return StreamStats{
		ID:                s.ID,
		EventCount:        eventCount,
		BufferLength:      s.BufferLength(),
		BufferSize:        s.BufferSize,
		BufferUtilization: s.BufferUtilization(),
		CreatedAt:         s.CreatedAt,
	}
}

// StreamStats contains stream statistics
type StreamStats struct {
	ID                string    `json:"id"`
	EventCount        int64     `json:"event_count"`
	BufferLength      int       `json:"buffer_length"`
	BufferSize        int       `json:"buffer_size"`
	BufferUtilization float64   `json:"buffer_utilization"`
	CreatedAt         time.Time `json:"created_at"`
}