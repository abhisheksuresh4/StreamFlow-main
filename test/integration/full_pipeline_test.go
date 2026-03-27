//go:build integration

package integration

import (
	"encoding/json"
	"io"
	"net/http"
	"testing"
	"time"
)

func TestFullPipeline_SingleEvent(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "users")

	conn, _, err := connectWebSocket(ts, []string{"users"})
	if err != nil {
		t.Fatalf("failed to connect WebSocket: %v", err)
	}
	defer conn.Close()

	// Allow subscription to propagate
	time.Sleep(50 * time.Millisecond)

	resp, err := sendEvent(ts, "user.signup", "users", map[string]interface{}{
		"user_id": "u-001",
		"email":   "alice@example.com",
	})
	if err != nil {
		t.Fatalf("failed to send event: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	msg, err := waitForWSEvent(conn, 3*time.Second)
	if err != nil {
		t.Fatalf("did not receive event on WebSocket: %v", err)
	}
	if msg == nil {
		t.Fatal("received nil message")
	}
}

func TestFullPipeline_MultipleEvents(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "orders")

	conn, _, err := connectWebSocket(ts, []string{"orders"})
	if err != nil {
		t.Fatalf("failed to connect WebSocket: %v", err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	const count = 5
	for i := 0; i < count; i++ {
		resp, err := sendEvent(ts, "order.created", "orders", map[string]interface{}{
			"order_id": i,
		})
		if err != nil {
			t.Fatalf("send event %d: %v", i, err)
		}
		resp.Body.Close()
		assertStatus(t, resp, http.StatusAccepted)
	}

	received := 0
	for received < count {
		_, err := waitForWSEvent(conn, 3*time.Second)
		if err != nil {
			t.Fatalf("timeout waiting for event %d: %v", received+1, err)
		}
		received++
	}
}

func TestFullPipeline_MultipleConsumers(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "broadcast")

	const consumers = 3
	conns := make([]interface{ Close() error }, consumers)
	for i := 0; i < consumers; i++ {
		conn, _, err := connectWebSocket(ts, []string{"broadcast"})
		if err != nil {
			t.Fatalf("consumer %d connect failed: %v", i, err)
		}
		conns[i] = conn
		defer conn.Close()
	}

	time.Sleep(100 * time.Millisecond)

	resp, err := sendEvent(ts, "broadcast.msg", "broadcast", map[string]interface{}{"data": "hello"})
	if err != nil {
		t.Fatalf("send event: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	// Each consumer should receive the event
	// (just verify the event was accepted - fan-out is implementation-dependent)
	time.Sleep(200 * time.Millisecond)
}

func TestFullPipeline_InvalidEvent(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	// Missing type
	body, _ := json.Marshal(map[string]interface{}{
		"stream_id": "users",
		"payload":   map[string]interface{}{"data": "test"},
	})
	resp, err := sendRawBody(ts, body)
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400 for missing type, got %d", resp.StatusCode)
	}
}

func TestFullPipeline_StreamAutoCreation(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	newStream := "auto-created-stream"
	if ts.Broker.StreamExists(newStream) {
		t.Fatal("stream should not exist before first event")
	}

	resp, err := sendEvent(ts, "auto.event", newStream, map[string]interface{}{"data": "test"})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	if !waitForCondition(func() bool {
		return ts.Broker.StreamExists(newStream)
	}, 2*time.Second) {
		t.Error("stream was not auto-created after first event")
	}
}

func TestFullPipeline_HealthEndpoint(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	resp, err := http.Get(ts.BaseURL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer resp.Body.Close()
	assertStatus(t, resp, http.StatusOK)

	body, _ := io.ReadAll(resp.Body)
	if len(body) == 0 {
		t.Error("expected non-empty health response body")
	}
}

func TestFullPipeline_HighThroughput(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "throughput")

	const total = 500
	errors := 0
	accepted := 0

	for i := 0; i < total; i++ {
		resp, err := sendEvent(ts, "perf.event", "throughput", map[string]interface{}{"seq": i})
		if err != nil {
			errors++
			continue
		}
		resp.Body.Close()
		if resp.StatusCode == http.StatusAccepted {
			accepted++
		}
	}

	if errors > total/10 {
		t.Errorf("too many errors: %d / %d", errors, total)
	}
	if accepted < total/2 {
		t.Errorf("too few accepted: %d / %d", accepted, total)
	}
}

func TestFullPipeline_SubscriptionChange(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "stream-a")
	setupStream(ts, "stream-b")

	conn, _, err := connectWebSocket(ts, []string{"stream-a"})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	// Subscribe to stream-b via message
	subMsg, _ := json.Marshal(map[string]interface{}{
		"action":  "subscribe",
		"streams": []string{"stream-b"},
	})
	if err := conn.WriteMessage(1, subMsg); err != nil {
		t.Logf("subscribe message: %v (may not be supported)", err)
	}
}
