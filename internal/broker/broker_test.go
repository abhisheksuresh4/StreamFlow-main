// internal/broker/broker_test.go
package broker

import (
	"context"
	"sync"
	"testing"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
)

// Helper to create test config
func testConfig() *config.BrokerConfig {
	return &config.BrokerConfig{
		BufferSize:      100,
		MaxStreams:      10,
		DefaultStreamID: "default",
		AutoCreate:      true,
	}
}

// Helper to create test event
func testEvent(streamID, eventType string) *models.Event {
	return &models.Event{
		ID:        "test-event-" + streamID,
		Type:      eventType,
		StreamID:  streamID,
		Timestamp: time.Now(),
		Payload:   map[string]interface{}{"test": "data"},
	}
}

// ============================================================================
// StreamManager Tests
// ============================================================================

func TestNewStreamManager(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	if sm == nil {
		t.Fatal("NewStreamManager returned nil")
	}

	if sm.GetStreamCount() != 0 {
		t.Error("New stream manager should have 0 streams")
	}
}

func TestStreamManager_CreateStream(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	stream, err := sm.CreateStream("test-stream")
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	if stream.ID != "test-stream" {
		t.Errorf("Expected stream ID 'test-stream', got '%s'", stream.ID)
	}

	if sm.GetStreamCount() != 1 {
		t.Errorf("Expected 1 stream, got %d", sm.GetStreamCount())
	}
}

func TestStreamManager_CreateStreamDuplicate(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	stream1, _ := sm.CreateStream("test-stream")
	stream2, err := sm.CreateStream("test-stream")

	if err != nil {
		t.Fatalf("Duplicate create should not error: %v", err)
	}

	if stream1 != stream2 {
		t.Error("Should return same stream instance")
	}

	if sm.GetStreamCount() != 1 {
		t.Error("Should still have only 1 stream")
	}
}

func TestStreamManager_CreateStreamMaxLimit(t *testing.T) {
	cfg := testConfig()
	cfg.MaxStreams = 3
	sm := NewStreamManager(cfg)

	// Create max streams
	for i := 0; i < 3; i++ {
		_, err := sm.CreateStream(string(rune('a' + i)))
		if err != nil {
			t.Fatalf("Failed to create stream %d: %v", i, err)
		}
	}

	// Exceed limit
	_, err := sm.CreateStream("overflow")
	if err != models.ErrMaxStreamsReached {
		t.Errorf("Expected ErrMaxStreamsReached, got: %v", err)
	}
}

func TestStreamManager_GetStream(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	created, _ := sm.CreateStream("test-stream")
	retrieved, err := sm.GetStream("test-stream")

	if err != nil {
		t.Fatalf("Failed to get stream: %v", err)
	}

	if retrieved != created {
		t.Error("Should return same stream instance")
	}
}

func TestStreamManager_GetStreamNotFound(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	_, err := sm.GetStream("nonexistent")
	if err != models.ErrStreamNotFound {
		t.Errorf("Expected ErrStreamNotFound, got: %v", err)
	}
}

func TestStreamManager_GetOrCreateStream(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	// Should create
	stream1, err := sm.GetOrCreateStream("new-stream")
	if err != nil {
		t.Fatalf("Failed to get or create: %v", err)
	}

	// Should return existing
	stream2, err := sm.GetOrCreateStream("new-stream")
	if err != nil {
		t.Fatalf("Failed to get existing: %v", err)
	}

	if stream1 != stream2 {
		t.Error("Should return same stream instance")
	}
}

func TestStreamManager_DeleteStream(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	sm.CreateStream("test-stream")

	err := sm.DeleteStream("test-stream")
	if err != nil {
		t.Fatalf("Failed to delete stream: %v", err)
	}

	if sm.StreamExists("test-stream") {
		t.Error("Stream should not exist after deletion")
	}
}

func TestStreamManager_DeleteStreamNotFound(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	err := sm.DeleteStream("nonexistent")
	if err != models.ErrStreamNotFound {
		t.Errorf("Expected ErrStreamNotFound, got: %v", err)
	}
}

func TestStreamManager_GetAllStreams(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	sm.CreateStream("stream-1")
	sm.CreateStream("stream-2")
	sm.CreateStream("stream-3")

	streams := sm.GetAllStreams()
	if len(streams) != 3 {
		t.Errorf("Expected 3 streams, got %d", len(streams))
	}
}

func TestStreamManager_GetStreamIDs(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	sm.CreateStream("alpha")
	sm.CreateStream("beta")

	ids := sm.GetStreamIDs()
	if len(ids) != 2 {
		t.Errorf("Expected 2 IDs, got %d", len(ids))
	}
}

func TestStreamManager_CloseAllStreams(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)

	sm.CreateStream("stream-1")
	sm.CreateStream("stream-2")

	sm.CloseAllStreams()

	if sm.GetStreamCount() != 0 {
		t.Errorf("Expected 0 streams after close, got %d", sm.GetStreamCount())
	}
}

func TestStreamManager_ConcurrentAccess(t *testing.T) {
	cfg := testConfig()
	cfg.MaxStreams = 100
	sm := NewStreamManager(cfg)

	var wg sync.WaitGroup
	numGoroutines := 50

	for i := 0; i < numGoroutines; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			streamID := string(rune('A' + id%26))
			sm.CreateStream(streamID)
			sm.GetStream(streamID)
			sm.StreamExists(streamID)
			sm.GetStreamCount()
		}(i)
	}

	wg.Wait()

	if sm.GetStreamCount() == 0 {
		t.Error("Should have created some streams")
	}
}

// ============================================================================
// Router Tests
// ============================================================================

func TestRouter_RouteEvent(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)
	inputChan := make(chan *models.Event, 10)

	router := NewRouter(sm, inputChan, "default", true)

	go router.Start()
	defer router.Stop()

	// Send event
	event := testEvent("test-stream", "user.signup")
	inputChan <- event

	time.Sleep(50 * time.Millisecond)

	if router.GetRoutedCount() != 1 {
		t.Errorf("Expected 1 routed event, got %d", router.GetRoutedCount())
	}

	stream, _ := sm.GetStream("test-stream")
	if stream.BufferLength() != 1 {
		t.Error("Event should be in stream buffer")
	}
}

func TestRouter_RouteToDefaultStream(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)
	inputChan := make(chan *models.Event, 10)

	router := NewRouter(sm, inputChan, "default-stream", true)

	go router.Start()
	defer router.Stop()

	// Send event with empty stream_id
	event := testEvent("", "user.signup")
	inputChan <- event

	time.Sleep(50 * time.Millisecond)

	if !sm.StreamExists("default-stream") {
		t.Error("Default stream should be created")
	}
}

func TestRouter_DropEventWhenBufferFull(t *testing.T) {
	cfg := testConfig()
	cfg.BufferSize = 2
	sm := NewStreamManager(cfg)
	inputChan := make(chan *models.Event, 10)

	router := NewRouter(sm, inputChan, "default", true)

	go router.Start()
	defer router.Stop()

	// Send more events than buffer can hold
	for i := 0; i < 5; i++ {
		inputChan <- testEvent("test-stream", "event")
	}

	time.Sleep(100 * time.Millisecond)

	if router.GetRoutedCount() != 2 {
		t.Errorf("Expected 2 routed events, got %d", router.GetRoutedCount())
	}

	if router.GetDroppedCount() != 3 {
		t.Errorf("Expected 3 dropped events, got %d", router.GetDroppedCount())
	}
}

func TestRouter_AutoCreateDisabled(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)
	inputChan := make(chan *models.Event, 10)

	router := NewRouter(sm, inputChan, "", false) // AutoCreate disabled

	go router.Start()
	defer router.Stop()

	// Send event to non-existent stream
	inputChan <- testEvent("nonexistent", "event")

	time.Sleep(50 * time.Millisecond)

	if router.GetDroppedCount() != 1 {
		t.Errorf("Expected 1 dropped event, got %d", router.GetDroppedCount())
	}
}

func TestRouter_NilEvent(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)
	inputChan := make(chan *models.Event, 10)

	router := NewRouter(sm, inputChan, "default", true)

	go router.Start()
	defer router.Stop()

	// Send nil event
	inputChan <- nil

	time.Sleep(50 * time.Millisecond)

	// Should not crash, and no events routed
	if router.GetRoutedCount() != 0 {
		t.Error("Nil event should not be routed")
	}
}

func TestRouter_Stop(t *testing.T) {
	cfg := testConfig()
	sm := NewStreamManager(cfg)
	inputChan := make(chan *models.Event, 10)

	router := NewRouter(sm, inputChan, "default", true)

	go router.Start()

	// Give it time to start
	time.Sleep(10 * time.Millisecond)

	// Stop should not hang
	done := make(chan struct{})
	go func() {
		router.Stop()
		close(done)
	}()

	select {
	case <-done:
		// Success
	case <-time.After(1 * time.Second):
		t.Error("Router.Stop() timed out")
	}
}

// ============================================================================
// Broker Tests
// ============================================================================

func TestNewBroker(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)

	if broker == nil {
		t.Fatal("NewBroker returned nil")
	}

	if broker.IsRunning() {
		t.Error("Broker should not be running after creation")
	}
}

func TestBroker_Start(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	err := broker.Start()

	if err != nil {
		t.Fatalf("Failed to start broker: %v", err)
	}

	if !broker.IsRunning() {
		t.Error("Broker should be running after Start")
	}

	broker.Stop(context.Background())
}

func TestBroker_StartCreatesDefaultStream(t *testing.T) {
	cfg := testConfig()
	cfg.DefaultStreamID = "my-default"
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	if !broker.StreamExists("my-default") {
		t.Error("Default stream should be created on start")
	}
}

func TestBroker_StartAlreadyRunning(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	err := broker.Start()
	if err != models.ErrBrokerAlreadyRunning {
		t.Errorf("Expected ErrBrokerAlreadyRunning, got: %v", err)
	}
}

func TestBroker_EventRouting(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	// Send events
	inputChan <- testEvent("stream-a", "type-a")
	inputChan <- testEvent("stream-b", "type-b")
	inputChan <- testEvent("stream-a", "type-a-2")

	time.Sleep(100 * time.Millisecond)

	streamA, _ := broker.GetStream("stream-a")
	if streamA.BufferLength() != 2 {
		t.Errorf("Stream A should have 2 events, got %d", streamA.BufferLength())
	}

	streamB, _ := broker.GetStream("stream-b")
	if streamB.BufferLength() != 1 {
		t.Errorf("Stream B should have 1 event, got %d", streamB.BufferLength())
	}
}

func TestBroker_CreateStream(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	stream, err := broker.CreateStream("new-stream")
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	if stream.ID != "new-stream" {
		t.Errorf("Expected stream ID 'new-stream', got '%s'", stream.ID)
	}
}

func TestBroker_GetStream(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	broker.CreateStream("test-stream")

	stream, err := broker.GetStream("test-stream")
	if err != nil {
		t.Fatalf("Failed to get stream: %v", err)
	}

	if stream.ID != "test-stream" {
		t.Error("Got wrong stream")
	}
}

func TestBroker_DeleteStream(t *testing.T) {
	cfg := &config.BrokerConfig{
		BufferSize:      100,
		MaxStreams:      10,
		DefaultStreamID: "",
		AutoCreate:      true,
	}

	inputChan := make(chan *models.Event, 10)
	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	// Create a temporary stream
	broker.CreateStream("temp-stream")

	// Delete it
	err := broker.DeleteStream("temp-stream")
	if err != nil {
		t.Fatalf("Failed to delete stream: %v", err)
	}

	// Verify stream is deleted
	_, err = broker.GetStream("temp-stream")
	if err == nil {
		t.Error("Expected error after deleting stream")
	}
}

func TestBroker_GetStats(t *testing.T) {
	cfg := &config.BrokerConfig{
		BufferSize:      100,
		MaxStreams:      10,
		DefaultStreamID: "default",
		AutoCreate:      true,
	}

	inputChan := make(chan *models.Event, 10)
	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	stats := broker.GetStats()

	if !stats["running"].(bool) {
		t.Error("Expected broker to be running")
	}

	if stats["buffer_size"].(int) != 100 {
		t.Errorf("Expected buffer size 100, got %v", stats["buffer_size"])
	}

	if stats["max_streams"].(int) != 10 {
		t.Errorf("Expected max streams 10, got %v", stats["max_streams"])
	}
}

func TestBroker_Stop(t *testing.T) {
	cfg := &config.BrokerConfig{
		BufferSize:      100,
		MaxStreams:      10,
		DefaultStreamID: "",
		AutoCreate:      true,
	}

	inputChan := make(chan *models.Event, 10)
	broker := NewBroker(cfg, inputChan)
	broker.Start()

	// Create some streams
	broker.CreateStream("stream-1")
	broker.CreateStream("stream-2")

	// Stop broker
	ctx := context.Background()
	err := broker.Stop(ctx)
	if err != nil {
		t.Fatalf("Failed to stop broker: %v", err)
	}

	// Verify all streams are closed
	if broker.streamManager.GetStreamCount() != 0 {
		t.Errorf("Expected 0 streams after stop, got %d", broker.streamManager.GetStreamCount())
	}
}

func TestBroker_Name(t *testing.T) {
	cfg := &config.BrokerConfig{}
	inputChan := make(chan *models.Event, 10)
	broker := NewBroker(cfg, inputChan)

	name := broker.Name()
	expected := "StreamBroker"

	if name != expected {
		t.Errorf("Expected name '%s', got '%s'", expected, name)
	}
}

func TestBroker_Shutdown(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := broker.Shutdown(ctx)
	if err != nil {
		t.Errorf("Shutdown failed: %v", err)
	}

	if broker.IsRunning() {
		t.Error("Broker should not be running after Shutdown")
	}
}

func TestBroker_ShutdownWithTimeout(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()

	// Very short timeout
	ctx, cancel := context.WithTimeout(context.Background(), 1*time.Nanosecond)
	defer cancel()

	// Should complete without hanging
	broker.Shutdown(ctx)
}

func TestBroker_ConcurrentEventRouting(t *testing.T) {
	cfg := testConfig()
	cfg.BufferSize = 1000
	inputChan := make(chan *models.Event, 1000)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	var wg sync.WaitGroup
	numProducers := 10
	eventsPerProducer := 100

	for i := 0; i < numProducers; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			streamID := string(rune('A' + id%5))
			for j := 0; j < eventsPerProducer; j++ {
				inputChan <- testEvent(streamID, "test")
			}
		}(i)
	}

	wg.Wait()
	time.Sleep(200 * time.Millisecond)

	stats := broker.GetStats()
	totalProcessed := stats["routed_count"].(int64) + stats["dropped_count"].(int64)
	expected := int64(numProducers * eventsPerProducer)

	if totalProcessed != expected {
		t.Errorf("Expected %d total events, got %d", expected, totalProcessed)
	}
}

func TestBroker_GetStreamCount(t *testing.T) {
	cfg := testConfig()
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	broker.CreateStream("s1")
	broker.CreateStream("s2")
	broker.CreateStream("s3")

	// +1 for default stream created on start
	expectedCount := 4

	if broker.GetStreamCount() != expectedCount {
		t.Errorf("Expected %d streams, got %d", expectedCount, broker.GetStreamCount())
	}
}

func TestBroker_GetAllStreams(t *testing.T) {
	cfg := testConfig()
	cfg.DefaultStreamID = "" // No default
	inputChan := make(chan *models.Event, 10)

	broker := NewBroker(cfg, inputChan)
	broker.Start()
	defer broker.Stop(context.Background())

	broker.CreateStream("alpha")
	broker.CreateStream("beta")

	streams := broker.GetAllStreams()
	if len(streams) != 2 {
		t.Errorf("Expected 2 streams, got %d", len(streams))
	}
}