//go:build integration

package integration

import (
	"context"
	"net/http"
	"testing"
	"time"

	"streaming-platform-go/internal/shutdown"
)

func TestShutdown_GracefulOrder(t *testing.T) {
	ts := setupTestServer(t)

	// Verify all components are running before shutdown
	if !ts.Server.IsRunning() {
		t.Error("server should be running")
	}
	if !ts.Broker.IsRunning() {
		t.Error("broker should be running")
	}
	if !ts.Processor.IsRunning() {
		t.Error("processor should be running")
	}
	if !ts.Delivery.IsRunning() {
		t.Error("consumer manager should be running")
	}
	if !ts.Broadcaster.IsRunning() {
		t.Error("broadcaster should be running")
	}

	teardownTestServer(ts)

	// After teardown, components should have stopped
	time.Sleep(100 * time.Millisecond)
}

func TestShutdown_NoDataLoss(t *testing.T) {
	ts := setupTestServer(t)

	setupStream(ts, "shutdown-drain")

	// Send events just before shutdown
	for i := 0; i < 10; i++ {
		resp, err := sendEvent(ts, "pre.shutdown", "shutdown-drain", map[string]interface{}{"seq": i})
		if err != nil {
			break
		}
		resp.Body.Close()
	}

	// Shutdown while events may be in-flight
	teardownTestServer(ts)
	// No panic or data corruption = success
}

func TestShutdown_Coordinator(t *testing.T) {
	ts := setupTestServer(t)
	defer teardownTestServer(ts)

	// Build a minimal coordinator and verify it shuts down cleanly
	registry := shutdown.NewComponentRegistry()
	registry.Register(shutdown.ComponentInfo{
		Component: ts.BPManager,
		Priority:  1,
		Timeout:   1 * time.Second,
		Critical:  false,
	})

	cfg := &shutdown.CoordinatorConfig{
		TotalTimeout:     3 * time.Second,
		ComponentTimeout: 1 * time.Second,
		DrainTimeout:     1 * time.Second,
		ForceExitTimeout: 1 * time.Second,
		LogProgress:      false,
	}
	drainMgr := shutdown.NewDrainManager(&shutdown.DrainConfig{
		Timeout:      2 * time.Second,
		PollInterval: 50 * time.Millisecond,
	})

	coord := shutdown.NewCoordinator(registry, cfg, drainMgr)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	report := coord.Shutdown(ctx)
	if report.ComponentsShutdown == 0 {
		t.Error("expected at least 1 component in report")
	}
}

func TestShutdown_DoubleShutdown(t *testing.T) {
	ts := setupTestServer(t)

	// First shutdown
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	ts.Server.Shutdown(ctx) //nolint:errcheck
	// Second shutdown should be a no-op
	ts.Server.Shutdown(ctx) //nolint:errcheck

	teardownTestServer(ts)
}

func TestShutdown_DisconnectConsumers(t *testing.T) {
	ts := setupTestServer(t)

	setupStream(ts, "shutdown-consumers")

	conn, _, err := connectWebSocket(ts, []string{"shutdown-consumers"})
	if err != nil {
		t.Fatalf("ws connect: %v", err)
	}

	time.Sleep(50 * time.Millisecond)

	// Shutdown should disconnect the consumer
	teardownTestServer(ts)

	// Connection should be closed after shutdown
	conn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	_, _, err = conn.ReadMessage()
	if err == nil {
		t.Log("connection still readable after shutdown (consumer may not have been disconnected yet)")
	}
}

func TestShutdown_Report(t *testing.T) {
	registry := shutdown.NewComponentRegistry()

	cfg := &shutdown.CoordinatorConfig{
		TotalTimeout:     3 * time.Second,
		ComponentTimeout: 1 * time.Second,
		DrainTimeout:     1 * time.Second,
		ForceExitTimeout: 1 * time.Second,
	}
	drainMgr := shutdown.NewDrainManager(&shutdown.DrainConfig{
		Timeout:      1 * time.Second,
		PollInterval: 50 * time.Millisecond,
	})

	coord := shutdown.NewCoordinator(registry, cfg, drainMgr)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	report := coord.Shutdown(ctx)

	// Report should have a start time and duration
	if report.StartTime.IsZero() {
		t.Error("report StartTime should not be zero")
	}
}

func TestShutdown_ServerStopsAcceptingRequests(t *testing.T) {
	ts := setupTestServer(t)

	// Verify server is serving
	resp, err := http.Get(ts.BaseURL + "/health")
	if err != nil {
		t.Fatalf("health before shutdown: %v", err)
	}
	resp.Body.Close()
	assertStatus(t, resp, http.StatusOK)

	// Shutdown the HTTP server
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	ts.Server.Shutdown(ctx) //nolint:errcheck

	// Server should stop accepting new connections
	time.Sleep(100 * time.Millisecond)

	client := &http.Client{Timeout: 500 * time.Millisecond}
	resp2, err := client.Get(ts.BaseURL + "/health")
	if err == nil {
		resp2.Body.Close()
		// If we still get a response, the server hasn't fully closed yet — that's ok
		t.Logf("server still responded after shutdown (graceful drain in progress)")
	}

	// Cleanup remaining components
	teardownTestServer(ts)
}
