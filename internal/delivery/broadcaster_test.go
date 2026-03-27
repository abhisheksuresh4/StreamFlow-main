// internal/delivery/broadcaster_test.go
package delivery

import (
	"context"
	"sync"
	"testing"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"
)

func testBroadcasterConfig() *config.BroadcasterConfig {
	return &config.BroadcasterConfig{
		DeliveryTimeout: 5,
		MaxRetries:      3,
		RetryDelay:      1,
		DropOnFull:      true,
		StatsInterval:   60,
	}
}

func newTestBroadcaster(t *testing.T) (*Broadcaster, *ConsumerManager, *SubscriptionManager) {
	t.Helper()
	sm := NewSubscriptionManager()
	mgrCfg := &config.ConsumerManagerConfig{
		MaxConsumers:    100,
		StaleTimeout:    300,
		CleanupInterval: 60,
		SendBufferSize:  256,
		WriteTimeout:    5,
		ReadTimeout:     10,
		PingInterval:    30,
		PongTimeout:     5,
		MaxMessageSize:  1024,
	}
	mgr := NewConsumerManager(mgrCfg, sm)
	mgr.Start()

	bCfg := testBroadcasterConfig()
	b := NewBroadcaster(mgr, sm, bCfg)

	return b, mgr, sm
}

func TestNewBroadcaster(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	if b == nil {
		t.Fatal("broadcaster should not be nil")
	}
	if b.IsRunning() {
		t.Error("broadcaster should not be running before Start")
	}
}

func TestBroadcaster_Start(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	err := b.Start()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer b.Stop(context.Background())

	if !b.IsRunning() {
		t.Error("broadcaster should be running after Start")
	}
}

func TestBroadcaster_StartAlreadyRunning(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	b.Start()
	defer b.Stop(context.Background())

	err := b.Start()
	if err != models.ErrBroadcasterAlreadyRunning {
		t.Errorf("expected ErrBroadcasterAlreadyRunning, got %v", err)
	}
}

func TestBroadcaster_Stop(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	b.Start()
	err := b.Stop(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if b.IsRunning() {
		t.Error("broadcaster should not be running after Stop")
	}
}

func TestBroadcaster_AddStream(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	ch := make(chan *models.Event, 10)
	b.AddStream("users", ch)

	stats := b.GetStats()
	if stats.ActiveStreams != 1 {
		t.Errorf("expected 1 active stream, got %d", stats.ActiveStreams)
	}
}

func TestBroadcaster_RemoveStream(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	ch := make(chan *models.Event, 10)
	b.AddStream("users", ch)
	b.RemoveStream("users")

	stats := b.GetStats()
	if stats.ActiveStreams != 0 {
		t.Errorf("expected 0 active streams, got %d", stats.ActiveStreams)
	}
}

func TestBroadcaster_BroadcastEvent(t *testing.T) {
	b, mgr, sm := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	// Create a consumer
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	cfg := testConsumerConfig()
	consumer := NewConsumer("broadcast-test-c1", serverConn, mgr, sm, cfg)
	mgr.Register(consumer)

	// Subscribe consumer to stream
	sm.Subscribe("broadcast-test-c1", "users")

	// Add stream and start
	inputCh := make(chan *models.Event, 10)
	b.AddStream("users", inputCh)
	b.Start()
	defer b.Stop(context.Background())

	// Send an event
	event := &models.Event{
		ID:       "evt-1",
		StreamID: "users",
		Type:     "user.signup",
		Payload:  map[string]interface{}{"name": "test"},
	}
	inputCh <- event

	// Wait for broadcast
	time.Sleep(200 * time.Millisecond)

	stats := b.GetStats()
	if stats.EventsBroadcast != 1 {
		t.Errorf("expected 1 event broadcast, got %d", stats.EventsBroadcast)
	}
}

func TestBroadcaster_NoSubscribers(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	inputCh := make(chan *models.Event, 10)
	b.AddStream("users", inputCh)
	b.Start()
	defer b.Stop(context.Background())

	event := &models.Event{
		ID:       "evt-2",
		StreamID: "users",
		Type:     "user.signup",
		Payload:  map[string]interface{}{"name": "test"},
	}
	inputCh <- event

	time.Sleep(100 * time.Millisecond)

	stats := b.GetStats()
	if stats.EventsBroadcast != 1 {
		t.Errorf("expected 1 event broadcast, got %d", stats.EventsBroadcast)
	}
	// No subscribers so 0 delivered
	if stats.EventsDelivered != 0 {
		t.Errorf("expected 0 delivered with no subscribers, got %d", stats.EventsDelivered)
	}
}

func TestBroadcaster_WildcardSubscriber(t *testing.T) {
	b, mgr, sm := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	cfg := testConsumerConfig()
	consumer := NewConsumer("wildcard-c1", serverConn, mgr, sm, cfg)
	mgr.Register(consumer)

	// Subscribe to wildcard
	sm.Subscribe("wildcard-c1", "*")

	inputCh := make(chan *models.Event, 10)
	b.AddStream("any-stream", inputCh)
	b.Start()
	defer b.Stop(context.Background())

	event := &models.Event{
		ID:       "evt-3",
		StreamID: "any-stream",
		Type:     "test.event",
		Payload:  map[string]interface{}{},
	}
	inputCh <- event

	time.Sleep(200 * time.Millisecond)

	stats := b.GetStats()
	if stats.EventsDelivered < 1 {
		t.Errorf("expected at least 1 delivered event for wildcard subscriber, got %d", stats.EventsDelivered)
	}
}

func TestBroadcaster_MultipleStreams(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	ch1 := make(chan *models.Event, 10)
	ch2 := make(chan *models.Event, 10)

	b.AddStream("users", ch1)
	b.AddStream("orders", ch2)

	stats := b.GetStats()
	if stats.ActiveStreams != 2 {
		t.Errorf("expected 2 active streams, got %d", stats.ActiveStreams)
	}
}

func TestBroadcaster_Name(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	if b.Name() != "Broadcaster" {
		t.Errorf("expected 'Broadcaster', got '%s'", b.Name())
	}
}

func TestBroadcaster_GetStats(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	ch := make(chan *models.Event, 10)
	b.AddStream("users", ch)

	stats := b.GetStats()
	if stats.ActiveStreams != 1 {
		t.Errorf("expected 1 active stream, got %d", stats.ActiveStreams)
	}
	if stats.EventsBroadcast != 0 {
		t.Errorf("expected 0 events broadcast, got %d", stats.EventsBroadcast)
	}

	if _, ok := stats.StreamStats["users"]; !ok {
		t.Error("expected stream stats for 'users'")
	}
}

func TestBroadcaster_ConcurrentBroadcast(t *testing.T) {
	b, mgr, sm := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	cfg := testConsumerConfig()
	consumer := NewConsumer("concurrent-c1", serverConn, mgr, sm, cfg)
	mgr.Register(consumer)
	sm.Subscribe("concurrent-c1", "users")

	inputCh := make(chan *models.Event, 100)
	b.AddStream("users", inputCh)
	b.Start()
	defer b.Stop(context.Background())

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			event := &models.Event{
				ID:       "evt-concurrent",
				StreamID: "users",
				Type:     "test.event",
				Payload:  map[string]interface{}{"n": n},
			}
			inputCh <- event
		}(i)
	}

	wg.Wait()
	time.Sleep(300 * time.Millisecond)

	stats := b.GetStats()
	if stats.EventsBroadcast < 20 {
		t.Errorf("expected at least 20 events broadcast, got %d", stats.EventsBroadcast)
	}
}

func TestBroadcaster_AddStreamWhileRunning(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	b.Start()
	defer b.Stop(context.Background())

	ch := make(chan *models.Event, 10)
	b.AddStream("dynamic-stream", ch)

	stats := b.GetStats()
	if stats.ActiveStreams != 1 {
		t.Errorf("expected 1 active stream after dynamic add, got %d", stats.ActiveStreams)
	}
}

func TestBroadcaster_ChannelClosed(t *testing.T) {
	b, mgr, _ := newTestBroadcaster(t)
	defer mgr.Stop(context.Background())

	inputCh := make(chan *models.Event, 10)
	b.AddStream("closing-stream", inputCh)
	b.Start()
	defer b.Stop(context.Background())

	// Close the input channel
	close(inputCh)

	// Give goroutine time to detect closure
	time.Sleep(100 * time.Millisecond)

	// Should not panic
}
