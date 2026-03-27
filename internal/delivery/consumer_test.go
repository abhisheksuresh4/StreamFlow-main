// internal/delivery/consumer_test.go
package delivery

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"streaming-platform-go/internal/config"
	"streaming-platform-go/internal/models"

	"github.com/gorilla/websocket"
)

// testConsumerConfig returns a default config for testing
func testConsumerConfig() *ConsumerConfig {
	return &ConsumerConfig{
		SendBufferSize: 64,
		WriteTimeout:   5 * time.Second,
		ReadTimeout:    10 * time.Second,
		PingInterval:   30 * time.Second,
		PongTimeout:    5 * time.Second,
		MaxMessageSize: 1024,
	}
}

// testManagerConfig returns a default manager config for testing
func testManagerConfig() *config.ConsumerManagerConfig {
	return &config.ConsumerManagerConfig{
		MaxConsumers:    100,
		StaleTimeout:    300,
		CleanupInterval: 60,
		SendBufferSize:  64,
		WriteTimeout:    5,
		ReadTimeout:     10,
		PingInterval:    30,
		PongTimeout:     5,
		MaxMessageSize:  1024,
	}
}

// createTestWSPair creates a client/server WebSocket pair for testing
func createTestWSPair(t *testing.T) (*websocket.Conn, *websocket.Conn, func()) {
	t.Helper()

	var serverConn *websocket.Conn
	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool { return true },
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		serverConn, err = upgrader.Upgrade(w, r, nil)
		if err != nil {
			t.Fatalf("upgrade failed: %v", err)
		}
	}))

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	clientConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		server.Close()
		t.Fatalf("dial failed: %v", err)
	}

	cleanup := func() {
		clientConn.Close()
		if serverConn != nil {
			serverConn.Close()
		}
		server.Close()
	}

	// Wait briefly for server side to accept
	time.Sleep(50 * time.Millisecond)

	return clientConn, serverConn, cleanup
}

func TestNewConsumer(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-consumer-1", serverConn, mgr, sm, cfg)

	if consumer == nil {
		t.Fatal("consumer should not be nil")
	}
	if consumer.ID != "test-consumer-1" {
		t.Errorf("expected ID 'test-consumer-1', got '%s'", consumer.ID)
	}
	if consumer.IsClosed() {
		t.Error("new consumer should not be closed")
	}
	if consumer.IsConnected() != true {
		t.Error("new consumer should be connected")
	}
}

func TestConsumer_Start(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	mgr.Start()
	defer mgr.Stop(nil)

	cfg := testConsumerConfig()
	consumer := NewConsumer("test-consumer-start", serverConn, mgr, sm, cfg)
	mgr.Register(consumer)

	// Start should not panic
	consumer.Start()

	time.Sleep(50 * time.Millisecond)

	if consumer.IsClosed() {
		t.Error("consumer should be running after Start")
	}
}

func TestConsumer_Stop(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-consumer-stop", serverConn, mgr, sm, cfg)

	consumer.Stop()

	if !consumer.IsClosed() {
		t.Error("consumer should be closed after Stop")
	}

	// Double stop should be safe
	consumer.Stop()
}

func TestConsumer_SendEvent(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-consumer-send-event", serverConn, mgr, sm, cfg)

	event := &models.Event{
		ID:       "evt-1",
		StreamID: "users",
		Type:     "user.signup",
		Payload:  map[string]interface{}{"name": "test"},
	}

	err := consumer.SendEvent(event)
	if err != nil {
		t.Fatalf("unexpected error sending event: %v", err)
	}
}

func TestConsumer_SendMessage(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-consumer-send-msg", serverConn, mgr, sm, cfg)

	msg := NewPongMessage()
	err := consumer.SendMessage(msg)
	if err != nil {
		t.Fatalf("unexpected error sending message: %v", err)
	}
}

func TestConsumer_SendBufferFull(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := &ConsumerConfig{
		SendBufferSize: 1, // Tiny buffer
		WriteTimeout:   5 * time.Second,
		ReadTimeout:    10 * time.Second,
		PingInterval:   30 * time.Second,
		PongTimeout:    5 * time.Second,
		MaxMessageSize: 1024,
	}

	consumer := NewConsumer("test-buffer-full", serverConn, mgr, sm, cfg)

	// Fill the buffer
	consumer.Send([]byte("first"))

	// Second send should return buffer full
	err := consumer.Send([]byte("second"))
	if err != models.ErrConsumerBufferFull {
		t.Errorf("expected ErrConsumerBufferFull, got %v", err)
	}
}

func TestConsumer_IsStale(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-stale", serverConn, mgr, sm, cfg)

	// Should not be stale with a large timeout
	if consumer.IsStale(1 * time.Hour) {
		t.Error("consumer should not be stale with 1 hour timeout")
	}

	// Should be stale with a very short timeout
	time.Sleep(10 * time.Millisecond)
	if !consumer.IsStale(1 * time.Millisecond) {
		t.Error("consumer should be stale with 1ms timeout")
	}
}

func TestConsumer_UpdateLastSeen(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-update-seen", serverConn, mgr, sm, cfg)

	time.Sleep(20 * time.Millisecond)
	consumer.UpdateLastSeen()

	// After UpdateLastSeen, should not be stale
	if consumer.IsStale(100 * time.Millisecond) {
		t.Error("consumer should not be stale after UpdateLastSeen")
	}
}

func TestConsumer_HandleSubscribe(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-handle-sub", serverConn, mgr, sm, cfg)

	req := &SubscribeRequest{
		Streams: []string{"users", "orders"},
	}
	consumer.handleSubscribe(req)

	if !sm.IsSubscribed("test-handle-sub", "users") {
		t.Error("should be subscribed to users")
	}
	if !sm.IsSubscribed("test-handle-sub", "orders") {
		t.Error("should be subscribed to orders")
	}
}

func TestConsumer_HandleUnsubscribe(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-handle-unsub", serverConn, mgr, sm, cfg)

	// Subscribe first
	sm.Subscribe("test-handle-unsub", "users")

	req := &UnsubscribeRequest{
		Streams: []string{"users"},
	}
	consumer.handleUnsubscribe(req)

	if sm.IsSubscribed("test-handle-unsub", "users") {
		t.Error("should not be subscribed to users after unsubscribe")
	}
}

func TestConsumer_HandlePing(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-handle-ping", serverConn, mgr, sm, cfg)

	// handlePing should not panic
	consumer.handlePing()

	// Should have queued a pong message
	select {
	case data := <-consumer.sendChan:
		if len(data) == 0 {
			t.Error("expected pong data")
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("expected pong message in send channel")
	}
}

func TestConsumer_HandleInvalid(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-invalid", serverConn, mgr, sm, cfg)

	// Invalid JSON
	consumer.handleMessage([]byte("not json"))

	// Should have sent an error message
	select {
	case data := <-consumer.sendChan:
		if len(data) == 0 {
			t.Error("expected error message data")
		}
	case <-time.After(100 * time.Millisecond):
		t.Error("expected error message in send channel")
	}
}

func TestConsumer_Stats(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-stats", serverConn, mgr, sm, cfg)

	sm.Subscribe("test-stats", "users")

	stats := consumer.GetStats()
	if stats.ID != "test-stats" {
		t.Errorf("expected ID 'test-stats', got '%s'", stats.ID)
	}
	if stats.EventsDelivered != 0 {
		t.Errorf("expected 0 delivered, got %d", stats.EventsDelivered)
	}
	if len(stats.Subscriptions) != 1 {
		t.Errorf("expected 1 subscription, got %d", len(stats.Subscriptions))
	}
}

func TestConsumer_ConcurrentSend(t *testing.T) {
	_, serverConn, cleanup := createTestWSPair(t)
	defer cleanup()

	sm := NewSubscriptionManager()
	mgr := NewConsumerManager(testManagerConfig(), sm)
	cfg := testConsumerConfig()

	consumer := NewConsumer("test-concurrent", serverConn, mgr, sm, cfg)

	var wg sync.WaitGroup
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			consumer.Send([]byte(`{"type":"pong"}`))
		}()
	}

	wg.Wait()
	// Should not panic or deadlock
}
