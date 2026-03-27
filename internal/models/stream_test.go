package models

import (
	"sync"
	"testing"
	"time"
)

func TestNewStream(t *testing.T) {
	stream := NewStream("test-stream", 100)

	if stream.ID != "test-stream" {
		t.Errorf("Expected ID 'test-stream', got '%s'", stream.ID)
	}

	if stream.BufferSize != 100 {
		t.Errorf("Expected BufferSize 100, got %d", stream.BufferSize)
	}

	if cap(stream.Channel) != 100 {
		t.Errorf("Expected channel capacity 100, got %d", cap(stream.Channel))
	}

	if stream.CreatedAt.IsZero() {
		t.Error("CreatedAt should be set")
	}

	if stream.EventCount != 0 {
		t.Error("EventCount should be 0 initially")
	}
}

func TestStreamIncrementCountConcurrent(t *testing.T) {
	stream := NewStream("test", 10)

	var wg sync.WaitGroup
	numGoroutines := 100
	incrementsPerGoroutine := 100

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < incrementsPerGoroutine; j++ {
				stream.IncrementCount()
			}
		}()
	}

	wg.Wait()

	expected := int64(numGoroutines * incrementsPerGoroutine)
	if stream.GetEventCount() != expected {
		t.Errorf("Expected %d, got %d", expected, stream.GetEventCount())
	}
}

func TestStream_Send(t *testing.T) {
	stream := NewStream("test-stream", 10)
	event := &Event{
		ID:       "123",
		Type:     "test",
		StreamID: "test-stream",
		Payload:  map[string]interface{}{"key": "value"},
	}

	err := stream.Send(event, 100*time.Millisecond)
	if err != nil {
		t.Errorf("Send failed: %v", err)
	}

	if stream.GetEventCount() != 1 {
		t.Errorf("Expected event count 1, got %d", stream.GetEventCount())
	}
}

func TestStreamBufferUtilization(t *testing.T) {
	stream := NewStream("test", 10)

	// Empty buffer
	if stream.BufferUtilization() != 0 {
		t.Error("Empty buffer should have 0 utilization")
	}

	// Add some events
	for i := 0; i < 5; i++ {
		stream.Channel <- &Event{ID: "test"}
	}

	utilization := stream.BufferUtilization()
	if utilization != 0.5 {
		t.Errorf("Expected 0.5 utilization, got %f", utilization)
	}

	// Fill buffer
	for i := 0; i < 5; i++ {
		stream.Channel <- &Event{ID: "test"}
	}

	if stream.BufferUtilization() != 1.0 {
		t.Error("Full buffer should have 1.0 utilization")
	}
}

func TestStreamBufferUtilizationZeroSize(t *testing.T) {
	stream := &Stream{
		ID:         "test",
		Channel:    make(chan *Event),
		BufferSize: 0,
	}

	if stream.BufferUtilization() != 0 {
		t.Error("Zero buffer size should return 0 utilization")
	}
}

func TestStreamBufferLength(t *testing.T) {
	stream := NewStream("test", 10)

	if stream.BufferLength() != 0 {
		t.Error("New stream should have 0 buffer length")
	}

	stream.Channel <- &Event{ID: "1"}
	stream.Channel <- &Event{ID: "2"}

	if stream.BufferLength() != 2 {
		t.Errorf("Expected buffer length 2, got %d", stream.BufferLength())
	}
}

func TestStreamIsFull(t *testing.T) {
	stream := NewStream("test", 2)

	if stream.IsFull() {
		t.Error("Empty stream should not be full")
	}

	stream.Channel <- &Event{ID: "1"}
	stream.Channel <- &Event{ID: "2"}

	if !stream.IsFull() {
		t.Error("Stream with full buffer should be full")
	}
}

func TestStreamIsEmpty(t *testing.T) {
	stream := NewStream("test", 10)

	if !stream.IsEmpty() {
		t.Error("New stream should be empty")
	}

	stream.Channel <- &Event{ID: "1"}

	if stream.IsEmpty() {
		t.Error("Stream with events should not be empty")
	}
}

func TestStreamStats(t *testing.T) {
	stream := NewStream("test-stream", 100)

	// Add some events
	for i := 0; i < 25; i++ {
		stream.Channel <- &Event{ID: "test"}
		stream.IncrementCount()
	}

	stats := stream.Stats()

	if stats.ID != "test-stream" {
		t.Errorf("Expected ID 'test-stream', got '%s'", stats.ID)
	}

	if stats.EventCount != 25 {
		t.Errorf("Expected EventCount 25, got %d", stats.EventCount)
	}

	if stats.BufferLength != 25 {
		t.Errorf("Expected BufferLength 25, got %d", stats.BufferLength)
	}

	if stats.BufferSize != 100 {
		t.Errorf("Expected BufferSize 100, got %d", stats.BufferSize)
	}

	if stats.BufferUtilization != 0.25 {
		t.Errorf("Expected BufferUtilization 0.25, got %f", stats.BufferUtilization)
	}

	if stats.CreatedAt.IsZero() {
		t.Error("CreatedAt should not be zero")
	}
}