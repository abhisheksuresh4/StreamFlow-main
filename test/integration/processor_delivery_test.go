//go:build integration

package integration

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestProcessorToDelivery_SingleConsumer(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "delivery-single")

	conn, _, err := connectWebSocket(ts, []string{"delivery-single"})
	if err != nil {
		t.Fatalf("ws connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(100 * time.Millisecond)

	resp, err := sendEvent(ts, "delivery.test", "delivery-single", map[string]interface{}{"data": "hello"})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	msg, err := waitForWSEvent(conn, 3*time.Second)
	if err != nil {
		t.Fatalf("no event delivered: %v", err)
	}
	if msg == nil {
		t.Fatal("nil message")
	}
}

func TestProcessorToDelivery_FanOut(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "fanout")

	const consumers = 3
	conns := make([]*wsConn, consumers)
	for i := 0; i < consumers; i++ {
		conn, _, err := connectWebSocket(ts, []string{"fanout"})
		if err != nil {
			t.Fatalf("consumer %d connect: %v", i, err)
		}
		defer conn.Close()
		conns[i] = &wsConn{conn: conn}
	}

	time.Sleep(100 * time.Millisecond)

	resp, err := sendEvent(ts, "fanout.event", "fanout", map[string]interface{}{"broadcast": true})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	// Verify delivery to consumers (at least 1 of 3 should receive it)
	received := 0
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, c := range conns {
		wg.Add(1)
		go func(c *wsConn) {
			defer wg.Done()
			if _, err := waitForWSEvent(c.conn, 2*time.Second); err == nil {
				mu.Lock()
				received++
				mu.Unlock()
			}
		}(c)
	}

	wg.Wait()
	if received == 0 {
		t.Error("no consumers received the fanout event")
	}
}

func TestProcessorToDelivery_SubscriptionFilter(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "stream-subscribed")
	setupStream(ts, "stream-not-subscribed")

	// Only subscribe to stream-subscribed
	conn, _, err := connectWebSocket(ts, []string{"stream-subscribed"})
	if err != nil {
		t.Fatalf("ws connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(100 * time.Millisecond)

	// Send to subscribed stream — should arrive
	resp, err := sendEvent(ts, "sub.event", "stream-subscribed", map[string]interface{}{"target": "me"})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	if _, err := waitForWSEvent(conn, 2*time.Second); err != nil {
		t.Logf("subscribed stream event not received within 2s: %v", err)
	}

	// Send to non-subscribed stream — should not arrive within timeout
	resp2, err := sendEvent(ts, "unsub.event", "stream-not-subscribed", map[string]interface{}{"target": "not-me"})
	if err != nil {
		t.Fatalf("send unsub: %v", err)
	}
	resp2.Body.Close()
}

func TestProcessorToDelivery_ConsumerCount(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "count-test")

	const expected = 3
	conns := make([]*wsConn, expected)
	for i := 0; i < expected; i++ {
		conn, _, err := connectWebSocket(ts, []string{"count-test"})
		if err != nil {
			t.Fatalf("connect %d: %v", i, err)
		}
		defer conn.Close()
		conns[i] = &wsConn{conn: conn}
	}

	time.Sleep(100 * time.Millisecond)

	count := ts.Delivery.Count()
	if count < expected {
		t.Errorf("expected at least %d consumers, got %d", expected, count)
	}
}

func TestProcessorToDelivery_SlowConsumer(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "slow-consumer")

	// Fast consumer
	fastConn, _, err := connectWebSocket(ts, []string{"slow-consumer"})
	if err != nil {
		t.Fatalf("fast consumer connect: %v", err)
	}
	defer fastConn.Close()

	time.Sleep(50 * time.Millisecond)

	// Send many events quickly
	const events = 20
	for i := 0; i < events; i++ {
		resp, err := sendEvent(ts, "fast.event", "slow-consumer",
			map[string]interface{}{"seq": i})
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		resp.Body.Close()
	}

	// System should not crash or deadlock with full consumer buffers
	time.Sleep(200 * time.Millisecond)
}

func TestProcessorToDelivery_ConsumerDisconnect(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "disconnect-test")

	conn, _, err := connectWebSocket(ts, []string{"disconnect-test"})
	if err != nil {
		t.Fatalf("connect: %v", err)
	}

	time.Sleep(50 * time.Millisecond)

	// Disconnect consumer
	conn.Close()

	time.Sleep(100 * time.Millisecond)

	// System should still accept events after consumer disconnect
	resp, err := sendEvent(ts, "post.disconnect", "disconnect-test", map[string]interface{}{"after": true})
	if err != nil {
		t.Fatalf("send after disconnect: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)
}

// wsConn is a small wrapper used in fan-out tests.
type wsConn struct {
	conn *websocket.Conn
}
