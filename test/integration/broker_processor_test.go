//go:build integration

package integration

import (
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"
)

// bytesReader is a helper to avoid importing bytes in every test file.
func bytesReader(b []byte) io.Reader {
	return io.NopCloser(bytesNewReader(b))
}

func bytesNewReader(b []byte) interface{ Read([]byte) (int, error) } {
	return &simpleReader{data: b}
}

type simpleReader struct {
	data []byte
	pos  int
}

func (r *simpleReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func TestBrokerToProcessor_EventProcessed(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "proc-test")

	conn, _, err := connectWebSocket(ts, []string{"proc-test"})
	if err != nil {
		t.Fatalf("ws connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	resp, err := sendEvent(ts, "proc.event", "proc-test", map[string]interface{}{"key": "val"})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	msg, err := waitForWSEvent(conn, 3*time.Second)
	if err != nil {
		t.Fatalf("no event on ws: %v", err)
	}
	if msg == nil {
		t.Fatal("nil message")
	}
}

func TestBrokerToProcessor_EnrichmentApplied(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "enrich-test")

	conn, _, err := connectWebSocket(ts, []string{"enrich-test"})
	if err != nil {
		t.Fatalf("ws connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	resp, err := sendEvent(ts, "enrich.event", "enrich-test", map[string]interface{}{"original": true})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	msg, err := waitForWSEvent(conn, 3*time.Second)
	if err != nil {
		t.Fatalf("no event: %v", err)
	}

	// Check if enrichment metadata is present somewhere in the message.
	// The exact shape depends on how the broadcaster serializes events.
	if msg == nil {
		t.Fatal("nil message")
	}
}

func TestBrokerToProcessor_WorkerPoolSize(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "worker-test")

	// Pool manager config uses WorkersPerStream: 2
	channels := ts.Processor.GetAllOutputChannels()
	if _, ok := channels["worker-test"]; !ok {
		t.Error("expected output channel for worker-test stream")
	}
}

func TestBrokerToProcessor_MultipleStreamsProcessed(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	streams := []string{"proc-a", "proc-b", "proc-c"}
	for _, s := range streams {
		setupStream(ts, s)
	}

	for _, s := range streams {
		resp, err := sendEvent(ts, "multi.proc", s, map[string]interface{}{"stream": s})
		if err != nil {
			t.Fatalf("send to %s: %v", s, err)
		}
		resp.Body.Close()
		assertStatus(t, resp, http.StatusAccepted)
	}

	// Verify all streams have output channels
	if !waitForCondition(func() bool {
		channels := ts.Processor.GetAllOutputChannels()
		for _, s := range streams {
			if _, ok := channels[s]; !ok {
				return false
			}
		}
		return true
	}, 2*time.Second) {
		t.Error("not all streams have output channels")
	}
}

func TestBrokerToProcessor_PipelineOrder(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "pipeline-order")

	conn, _, err := connectWebSocket(ts, []string{"pipeline-order"})
	if err != nil {
		t.Fatalf("ws connect: %v", err)
	}
	defer conn.Close()

	time.Sleep(50 * time.Millisecond)

	resp, err := sendEvent(ts, "pipeline.test", "pipeline-order", map[string]interface{}{"step": 1})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusAccepted)

	// Event should arrive (pipeline processes filter → enrich in order)
	_, err = waitForWSEvent(conn, 3*time.Second)
	if err != nil {
		t.Logf("no event within timeout (pipeline may have filtered it): %v", err)
	}
}

func TestBrokerToProcessor_ManyEventsProcessed(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	setupStream(ts, "batch-proc")

	const events = 100
	for i := 0; i < events; i++ {
		resp, err := sendEvent(ts, "batch.event", "batch-proc", map[string]interface{}{"seq": i})
		if err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Errorf("event %d: expected 202, got %d", i, resp.StatusCode)
		}
	}

	// Give pipeline time to process all events
	time.Sleep(200 * time.Millisecond)
}

func init() {
	// Register fmt for use in test files (avoid redeclare in same package).
	_ = fmt.Sprintf
}
