// internal/delivery/websocket_test.go
package delivery

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"streaming-platform-go/internal/config"

	"github.com/gorilla/websocket"
)

func testWebSocketConfig() *config.WebSocketConfig {
	return &config.WebSocketConfig{
		ReadBufferSize:    1024,
		WriteBufferSize:   1024,
		AllowedOrigins:    []string{"*"},
		AllowAllOrigins:   true,
		EnableCompression: false,
		HandshakeTimeout:  5,
	}
}

func setupWSTestServer(t *testing.T, maxConsumers int) (*httptest.Server, *ConsumerManager, func()) {
	t.Helper()

	sm := NewSubscriptionManager()
	mgrCfg := &config.ConsumerManagerConfig{
		MaxConsumers:    maxConsumers,
		StaleTimeout:    300,
		CleanupInterval: 60,
		SendBufferSize:  64,
		WriteTimeout:    5,
		ReadTimeout:     60,
		PingInterval:    30,
		PongTimeout:     5,
		MaxMessageSize:  1024,
	}
	mgr := NewConsumerManager(mgrCfg, sm)
	mgr.Start()

	wsCfg := testWebSocketConfig()
	handler := NewWebSocketHandler(mgr, nil, wsCfg)

	server := httptest.NewServer(handler)

	cleanup := func() {
		mgr.Stop(nil)
		server.Close()
	}

	return server, mgr, cleanup
}

func TestNewWebSocketHandler(t *testing.T) {
	sm := NewSubscriptionManager()
	mgrCfg := testManagerConfig()
	mgr := NewConsumerManager(mgrCfg, sm)
	wsCfg := testWebSocketConfig()

	handler := NewWebSocketHandler(mgr, nil, wsCfg)
	if handler == nil {
		t.Fatal("handler should not be nil")
	}
}

func TestHandleUpgrade_Success(t *testing.T) {
	server, mgr, cleanup := setupWSTestServer(t, 100)
	defer cleanup()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("expected successful connection, got error: %v", err)
	}
	defer conn.Close()

	// Wait for registration
	time.Sleep(100 * time.Millisecond)

	if mgr.Count() != 1 {
		t.Errorf("expected 1 connected consumer, got %d", mgr.Count())
	}
}

func TestHandleUpgrade_WithInitialStreams(t *testing.T) {
	server, mgr, cleanup := setupWSTestServer(t, 100)
	defer cleanup()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "?streams=users,orders"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("expected successful connection, got error: %v", err)
	}
	defer conn.Close()

	time.Sleep(100 * time.Millisecond)

	sm := mgr.GetSubscriptionManager()

	// Get the registered consumer ID
	all := mgr.GetAll()
	if len(all) != 1 {
		t.Fatalf("expected 1 consumer, got %d", len(all))
	}

	consumerID := all[0].ID
	if !sm.IsSubscribed(consumerID, "users") {
		t.Error("consumer should be subscribed to 'users'")
	}
	if !sm.IsSubscribed(consumerID, "orders") {
		t.Error("consumer should be subscribed to 'orders'")
	}
}

func TestHandleUpgrade_MaxConsumersReached(t *testing.T) {
	server, _, cleanup := setupWSTestServer(t, 1) // max 1
	defer cleanup()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	// First connection should succeed
	conn1, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("first connection should succeed: %v", err)
	}
	defer conn1.Close()

	time.Sleep(100 * time.Millisecond)

	// Second connection should fail
	_, resp, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err == nil {
		t.Error("second connection should have failed")
	}
	if resp != nil && resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("expected status 503, got %d", resp.StatusCode)
	}
}

func TestHandleUpgrade_MethodNotAllowed(t *testing.T) {
	sm := NewSubscriptionManager()
	mgrCfg := testManagerConfig()
	mgr := NewConsumerManager(mgrCfg, sm)
	mgr.Start()
	defer mgr.Stop(nil)

	wsCfg := testWebSocketConfig()
	handler := NewWebSocketHandler(mgr, nil, wsCfg)

	// Send POST instead of GET
	req := httptest.NewRequest(http.MethodPost, "/ws", nil)
	w := httptest.NewRecorder()

	handler.ServeHTTP(w, req)

	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("expected status 405, got %d", w.Code)
	}
}

func TestHandleUpgrade_WelcomeMessage(t *testing.T) {
	server, _, cleanup := setupWSTestServer(t, 100)
	defer cleanup()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http") + "?streams=users"
	conn, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	// Read the welcome (connected) message
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, message, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("failed to read welcome message: %v", err)
	}

	if len(message) == 0 {
		t.Error("expected non-empty welcome message")
	}

	// Should contain the connected message type
	if !strings.Contains(string(message), "connected") {
		t.Errorf("welcome message should contain 'connected', got: %s", string(message))
	}
}

func TestCheckOrigin_AllowAll(t *testing.T) {
	sm := NewSubscriptionManager()
	mgrCfg := testManagerConfig()
	mgr := NewConsumerManager(mgrCfg, sm)

	wsCfg := &config.WebSocketConfig{
		AllowAllOrigins: true,
	}
	handler := NewWebSocketHandler(mgr, nil, wsCfg)

	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	req.Header.Set("Origin", "http://evil.com")

	if !handler.checkOrigin(req) {
		t.Error("should allow all origins when AllowAllOrigins is true")
	}
}

func TestCheckOrigin_RestrictedOrigins(t *testing.T) {
	sm := NewSubscriptionManager()
	mgrCfg := testManagerConfig()
	mgr := NewConsumerManager(mgrCfg, sm)

	wsCfg := &config.WebSocketConfig{
		AllowAllOrigins: false,
		AllowedOrigins:  []string{"http://example.com"},
	}
	handler := NewWebSocketHandler(mgr, nil, wsCfg)

	// Allowed origin
	req := httptest.NewRequest(http.MethodGet, "/ws", nil)
	req.Header.Set("Origin", "http://example.com")
	if !handler.checkOrigin(req) {
		t.Error("should allow configured origin")
	}

	// Disallowed origin
	req = httptest.NewRequest(http.MethodGet, "/ws", nil)
	req.Header.Set("Origin", "http://evil.com")
	if handler.checkOrigin(req) {
		t.Error("should reject unconfigured origin")
	}
}

func TestParseInitialSubscriptions(t *testing.T) {
	sm := NewSubscriptionManager()
	mgrCfg := testManagerConfig()
	mgr := NewConsumerManager(mgrCfg, sm)
	wsCfg := testWebSocketConfig()
	handler := NewWebSocketHandler(mgr, nil, wsCfg)

	tests := []struct {
		name     string
		query    string
		expected int
	}{
		{"no streams", "", 0},
		{"single stream", "streams=users", 1},
		{"multiple streams", "streams=users,orders,payments", 3},
		{"with spaces", "streams=users,%20orders,%20payments", 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			url := "/ws"
			if tt.query != "" {
				url += "?" + tt.query
			}
			req := httptest.NewRequest(http.MethodGet, url, nil)
			streams := handler.parseInitialSubscriptions(req)
			if len(streams) != tt.expected {
				t.Errorf("expected %d streams, got %d", tt.expected, len(streams))
			}
		})
	}
}
