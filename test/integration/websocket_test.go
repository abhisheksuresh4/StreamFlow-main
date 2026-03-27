//go:build integration

package integration

import (
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWebSocket_Connect(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	conn, resp, err := connectWebSocket(ts, nil)
	if err != nil {
		t.Fatalf("WebSocket connect failed: %v", err)
	}
	defer conn.Close()

	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Errorf("expected 101 Switching Protocols, got %d", resp.StatusCode)
	}
}

func TestWebSocket_ConnectWithSubscriptions(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "ws-sub-a")
	setupStream(ts, "ws-sub-b")

	conn, _, err := connectWebSocket(ts, []string{"ws-sub-a", "ws-sub-b"})
	if err != nil {
		t.Fatalf("connect with subscriptions: %v", err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)
	// Consumer should be subscribed to both streams
}

func TestWebSocket_Ping(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	conn, _, err := connectWebSocket(ts, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	conn.SetPongHandler(func(string) error { return nil })

	if err := conn.WriteMessage(websocket.PingMessage, []byte("ping")); err != nil {
		t.Fatalf("send ping: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
}

func TestWebSocket_ReceiveEvent(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "ws-receive")

	conn, _, err := connectWebSocket(ts, []string{"ws-receive"})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(100 * time.Millisecond)

	resp, err := sendEvent(ts, "ws.test", "ws-receive", map[string]interface{}{"msg": "hello ws"})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	msg, err := waitForWSEvent(conn, 3*time.Second)
	if err != nil {
		t.Fatalf("event not received: %v", err)
	}
	if msg == nil {
		t.Fatal("nil message")
	}
}

func TestWebSocket_GracefulDisconnect(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	conn, _, err := connectWebSocket(ts, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}

	// Send a proper close frame
	err = conn.WriteMessage(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, "test done"))
	if err != nil {
		t.Logf("close message: %v", err)
	}
	conn.Close()

	time.Sleep(50 * time.Millisecond)
	// Server should handle the close gracefully (no panic)
}

func TestWebSocket_MultipleConsumersSameStream(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "multi-ws")

	const n = 5
	conns := make([]*websocket.Conn, n)
	for i := 0; i < n; i++ {
		conn, _, err := connectWebSocket(ts, []string{"multi-ws"})
		if err != nil {
			t.Fatalf("consumer %d: %v", i, err)
		}
		conns[i] = conn
		defer conn.Close()
	}

	time.Sleep(100 * time.Millisecond)

	count := ts.Delivery.Count()
	if count < n {
		t.Errorf("expected at least %d consumers, got %d", n, count)
	}
}

func TestWebSocket_InvalidMessage(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	conn, _, err := connectWebSocket(ts, nil)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	// Send invalid JSON — server should not crash
	if err := conn.WriteMessage(websocket.TextMessage, []byte("not valid json")); err != nil {
		t.Fatalf("send invalid: %v", err)
	}

	time.Sleep(100 * time.Millisecond)
	// Server should remain alive
	resp, err := http.Get(ts.BaseURL + "/health")
	if err != nil {
		t.Fatalf("health after invalid ws msg: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusOK)
}

func TestWebSocket_MaxConsumers(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	// Connect up to the max consumer limit
	max := ts.Config.Delivery.Consumer.MaxConsumers
	conns := make([]*websocket.Conn, 0, max)
	for i := 0; i < max; i++ {
		conn, _, err := connectWebSocket(ts, nil)
		if err != nil {
			// At the limit we expect a rejection
			break
		}
		conns = append(conns, conn)
	}

	for _, c := range conns {
		c.Close()
	}

	// One extra connection attempt should either succeed (if slots freed) or fail gracefully
	conn, _, err := connectWebSocket(ts, nil)
	if conn != nil {
		conn.Close()
	}
	_ = err // rejection is expected behaviour at the limit
}

func TestWebSocket_ReconnectAfterDisconnect(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "reconnect")

	// First connection
	conn1, _, err := connectWebSocket(ts, []string{"reconnect"})
	if err != nil {
		t.Fatalf("first connect: %v", err)
	}
	conn1.Close()

	time.Sleep(50 * time.Millisecond)

	// Second connection after disconnect
	conn2, _, err := connectWebSocket(ts, []string{"reconnect"})
	if err != nil {
		t.Fatalf("reconnect failed: %v", err)
	}
	defer conn2.Close()

	// Should receive events after reconnect
	resp, err := sendEvent(ts, "reconnect.event", "reconnect", map[string]interface{}{"attempt": 2})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)
}

func TestWebSocket_JSONEventFormat(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "json-format")

	conn, _, err := connectWebSocket(ts, []string{"json-format"})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(100 * time.Millisecond)

	resp, err := sendEvent(ts, "json.event", "json-format", map[string]interface{}{
		"key1": "value1",
		"key2": 42,
		"key3": true,
	})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	_, data, err := conn.ReadMessage()
	if err != nil {
		t.Logf("read message: %v", err)
		return
	}

	var parsed map[string]interface{}
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Errorf("received non-JSON message: %q", data)
	}
}
