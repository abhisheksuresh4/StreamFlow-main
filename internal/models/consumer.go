package models

import (
	"sync"
	"time"
)

// Consumer represents a client consuming events from streams
type Consumer struct {
	ID            string
	StreamIDs     []string
	DeliveryChan  chan *Event
	CreatedAt     time.Time
	LastSeen      time.Time
	EventsReceived int64
	mu            sync.Mutex
}

// NewConsumer creates a new consumer
func NewConsumer(id string, streamIDs []string, bufferSize int) *Consumer {
	return &Consumer{
		ID:           id,
		StreamIDs:    streamIDs,
		DeliveryChan: make(chan *Event, bufferSize),
		CreatedAt:    time.Now(),
		LastSeen:     time.Now(),
	}
}

// IsSubscribed checks if consumer is subscribed to a stream
func (c *Consumer) IsSubscribed(streamID string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, id := range c.StreamIDs {
		if id == streamID || id == "*" {
			return true
		}
	}
	return false
}

// UpdateLastSeen updates the last activity timestamp
func (c *Consumer) UpdateLastSeen() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.LastSeen = time.Now()
}

// IncrementEventCount increments the received event counter
func (c *Consumer) IncrementEventCount() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.EventsReceived++
}

// GetEventCount returns total events received
func (c *Consumer) GetEventCount() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.EventsReceived
}

// IsStale checks if consumer hasn't been active for given duration
func (c *Consumer) IsStale(timeout time.Duration) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Since(c.LastSeen) > timeout
}

// Close safely closes the delivery channel
func (c *Consumer) Close() {
	close(c.DeliveryChan)
}