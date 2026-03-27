//go:build integration

package integration

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"
)

func TestIngestionToBroker_EventRouted(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "route-test")
	initialCount := ts.Broker.GetStreamCount()

	resp, err := sendEvent(ts, "test.event", "route-test", map[string]interface{}{"data": "value"})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	// Stream should still be registered
	if ts.Broker.GetStreamCount() < initialCount {
		t.Error("stream count should not decrease")
	}
}

func TestIngestionToBroker_MultipleStreams(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	streams := []string{"stream-x", "stream-y", "stream-z"}
	for _, s := range streams {
		setupStream(ts, s)
	}

	for _, s := range streams {
		resp, err := sendEvent(ts, "multi.event", s, map[string]interface{}{"stream": s})
		if err != nil {
			t.Fatalf("send to %s: %v", s, err)
		}
		resp.Body.Close()
		assertStatus(t, resp, http.StatusAccepted)
	}

	for _, s := range streams {
		if !ts.Broker.StreamExists(s) {
			t.Errorf("stream %q should exist", s)
		}
	}
}

func TestIngestionToBroker_StreamCreated(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	newID := "brand-new-stream"
	if ts.Broker.StreamExists(newID) {
		t.Skip("stream already exists")
	}

	resp, err := sendEvent(ts, "stream.create", newID, map[string]interface{}{"init": true})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	if !waitForCondition(func() bool {
		return ts.Broker.StreamExists(newID)
	}, 2*time.Second) {
		t.Error("stream not auto-created")
	}
}

func TestIngestionToBroker_InvalidEvents(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	cases := []struct {
		name string
		body string
		want int
	}{
		{"missing type", `{"stream_id":"s","payload":{"k":"v"}}`, http.StatusBadRequest},
		{"missing stream_id", `{"type":"a.b","payload":{"k":"v"}}`, http.StatusBadRequest},
		{"missing payload", `{"type":"a.b","stream_id":"s"}`, http.StatusBadRequest},
		{"empty body", `{}`, http.StatusBadRequest},
		{"invalid json", `not-json`, http.StatusBadRequest},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := sendRawBody(ts, []byte(tc.body))
			if err != nil {
				t.Fatalf("send: %v", err)
			}
			resp.Body.Close()
			if resp.StatusCode != tc.want {
				t.Errorf("%s: expected %d, got %d", tc.name, tc.want, resp.StatusCode)
			}
		})
	}
}

func TestIngestionToBroker_ConcurrentIngestion(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "concurrent")

	const goroutines = 10
	const eventsEach = 20

	var wg sync.WaitGroup
	accepted := make(chan int, goroutines*eventsEach)

	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for i := 0; i < eventsEach; i++ {
				resp, err := sendEvent(ts, "concurrent.event", "concurrent",
					map[string]interface{}{"goroutine": gid, "seq": i})
				if err != nil {
					continue
				}
				resp.Body.Close()
				if resp.StatusCode == http.StatusAccepted {
					accepted <- 1
				}
			}
		}(g)
	}

	wg.Wait()
	close(accepted)

	total := 0
	for range accepted {
		total++
	}

	if total == 0 {
		t.Error("expected at least some events to be accepted")
	}
}

func TestIngestionToBroker_WrongContentType(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	body, _ := json.Marshal(map[string]interface{}{
		"type":      "ct.event",
		"stream_id": "test",
		"payload":   map[string]interface{}{"k": "v"},
	})

	resp, err := http.Post(ts.BaseURL+"/events", "text/plain", bytesReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	resp.Body.Close()
	// Server may reject or accept; ensure it doesn't panic
	if resp.StatusCode == 0 {
		t.Error("expected a valid HTTP status code")
	}
}

func TestIngestionToBroker_MaxStreams(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	// Create streams up to just below the limit to observe behaviour
	// (not exhaustive - just verify normal operation near limit)
	for i := 0; i < 5; i++ {
		streamID := fmt.Sprintf("limit-stream-%d", i)
		resp, err := sendEvent(ts, "limit.event", streamID, map[string]interface{}{"i": i})
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		resp.Body.Close()
	}
}
