// internal/metrics/exporter_test.go
package metrics

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func newTestExporter() *Exporter {
	collector := NewCollector(&CollectorConfig{
		Prefix:              "test",
		CollectInterval:     time.Second,
		EnableSystemMetrics: false,
	})

	// Register some metrics for testing
	reg := collector.GetRegistry()
	reg.RegisterCounter("ingestion_events_total", "Total events", nil).Add(100)
	reg.RegisterGauge("broker_streams_active", "Active streams", nil).Set(5)
	reg.RegisterHistogram("ingestion_request_duration_ms", "Request latency", nil, DefaultDurationBuckets)

	snapshotHistory := NewSnapshotHistory(10)
	healthChecker := NewHealthChecker(time.Second)

	return NewExporter(collector, snapshotHistory, healthChecker, &ExporterConfig{})
}

func TestNewExporter(t *testing.T) {
	e := newTestExporter()
	if e == nil {
		t.Fatal("expected non-nil exporter")
	}
}

func TestExporter_HandleMetrics(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := httptest.NewRecorder()

	e.HandleMetrics(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	body := w.Body.String()
	if !strings.Contains(body, "test_ingestion_events_total") {
		t.Error("expected metric test_ingestion_events_total in output")
	}
	if !strings.Contains(body, "# TYPE") {
		t.Error("expected Prometheus TYPE header in output")
	}
	if !strings.Contains(body, "# HELP") {
		t.Error("expected Prometheus HELP header in output")
	}
}

func TestExporter_HandleMetrics_MethodNotAllowed(t *testing.T) {
	e := newTestExporter()
	req := httptest.NewRequest(http.MethodPost, "/metrics", nil)
	w := httptest.NewRecorder()

	e.HandleMetrics(w, req)

	if w.Code != http.StatusMethodNotAllowed {
		t.Errorf("expected 405, got %d", w.Code)
	}
}

func TestExporter_HandleStats(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	w := httptest.NewRecorder()

	e.HandleStats(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var result map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}

	if _, ok := result["timestamp"]; !ok {
		t.Error("expected timestamp in response")
	}
	if _, ok := result["ingestion"]; !ok {
		t.Error("expected ingestion in response")
	}
	if _, ok := result["broker"]; !ok {
		t.Error("expected broker in response")
	}
	if _, ok := result["system"]; !ok {
		t.Error("expected system in response")
	}
}

func TestExporter_HandleSnapshot(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/stats/snapshot", nil)
	w := httptest.NewRecorder()

	e.HandleSnapshot(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var snap Snapshot
	if err := json.Unmarshal(w.Body.Bytes(), &snap); err != nil {
		t.Fatalf("invalid JSON response: %v", err)
	}
}

func TestExporter_HandleHistory(t *testing.T) {
	e := newTestExporter()

	// Add some snapshots
	e.snapshotHistory.Add(&Snapshot{Timestamp: time.Now()})
	e.snapshotHistory.Add(&Snapshot{Timestamp: time.Now()})

	req := httptest.NewRequest(http.MethodGet, "/stats/history", nil)
	w := httptest.NewRecorder()

	e.HandleHistory(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var result map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &result)
	if result["count"].(float64) != 2 {
		t.Errorf("expected 2 snapshots in history, got %v", result["count"])
	}
}

func TestExporter_HandleStreamStats(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/stats/streams", nil)
	w := httptest.NewRecorder()

	e.HandleStreamStats(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestExporter_HandleConsumerStats(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/stats/consumers", nil)
	w := httptest.NewRecorder()

	e.HandleConsumerStats(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestExporter_HandleHealth(t *testing.T) {
	e := newTestExporter()
	e.healthChecker.Register(&alwaysHealthyCheck{name: "test"})

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()

	e.HandleHealth(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}

	var result map[string]interface{}
	json.Unmarshal(w.Body.Bytes(), &result)
	if result["status"] != "healthy" {
		t.Errorf("expected healthy status, got %v", result["status"])
	}
}

func TestExporter_HandleHealth_Unhealthy(t *testing.T) {
	e := newTestExporter()
	e.healthChecker.Register(&alwaysUnhealthyCheck{name: "broken"})

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()

	e.HandleHealth(w, req)

	if w.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503, got %d", w.Code)
	}
}

func TestExporter_HandleReady(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/health/ready", nil)
	w := httptest.NewRecorder()

	e.HandleReady(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestExporter_HandleLive(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/health/live", nil)
	w := httptest.NewRecorder()

	e.HandleLive(w, req)

	if w.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", w.Code)
	}
}

func TestExporter_PrometheusFormat(t *testing.T) {
	e := newTestExporter()
	reg := e.collector.GetRegistry()

	// Add a histogram observation
	h, _ := reg.GetHistogram("ingestion_request_duration_ms")
	h.Observe(5)
	h.Observe(10)

	output := e.formatPrometheus(reg)

	// Should contain counter
	if !strings.Contains(output, "# TYPE test_ingestion_events_total counter") {
		t.Error("expected counter TYPE line")
	}

	// Should contain gauge
	if !strings.Contains(output, "# TYPE test_broker_streams_active gauge") {
		t.Error("expected gauge TYPE line")
	}

	// Should contain histogram buckets
	if !strings.Contains(output, "_bucket{le=") {
		t.Error("expected histogram bucket entries")
	}
	if !strings.Contains(output, "_sum") {
		t.Error("expected histogram sum")
	}
	if !strings.Contains(output, "_count") {
		t.Error("expected histogram count")
	}
}

func TestExporter_JSONFormat(t *testing.T) {
	e := newTestExporter()

	req := httptest.NewRequest(http.MethodGet, "/stats", nil)
	w := httptest.NewRecorder()

	e.HandleStats(w, req)

	if ct := w.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("expected Content-Type application/json, got %q", ct)
	}

	// Valid JSON
	var result map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil {
		t.Fatalf("response is not valid JSON: %v", err)
	}
}

func TestExporter_RegisterRoutes(t *testing.T) {
	e := newTestExporter()
	mux := http.NewServeMux()
	e.RegisterRoutes(mux)

	// Test the routes are registered by making requests
	paths := []string{
		"/metrics",
		"/stats",
		"/stats/snapshot",
		"/stats/history",
		"/stats/streams",
		"/stats/consumers",
		"/health",
		"/health/ready",
		"/health/live",
	}

	for _, path := range paths {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)

		if w.Code == http.StatusNotFound {
			t.Errorf("route %s not registered (got 404)", path)
		}
	}
}

func TestFormatLabels(t *testing.T) {
	if formatLabels(nil) != "" {
		t.Error("expected empty string for nil labels")
	}
	if formatLabels(map[string]string{}) != "" {
		t.Error("expected empty string for empty labels")
	}

	result := formatLabels(map[string]string{"env": "prod"})
	if result != `{env="prod"}` {
		t.Errorf("unexpected labels format: %q", result)
	}
}
