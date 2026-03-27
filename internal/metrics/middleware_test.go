// internal/metrics/middleware_test.go
package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// ============================================================================
// MetricsMiddleware Tests
// ============================================================================

func TestNewMetricsMiddleware(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	if mw == nil {
		t.Fatal("expected middleware, got nil")
	}
	if mw.registry != registry {
		t.Error("expected registry to be set")
	}
	if mw.requestsTotal == nil {
		t.Error("expected requestsTotal counter")
	}
	if mw.requestDuration == nil {
		t.Error("expected requestDuration histogram")
	}
	if mw.requestSize == nil {
		t.Error("expected requestSize histogram")
	}
	if mw.responseSize == nil {
		t.Error("expected responseSize histogram")
	}
	if mw.activeGauge == nil {
		t.Error("expected activeGauge gauge")
	}
	if mw.errorCount == nil {
		t.Error("expected errorCount counter")
	}
}

func TestMetricsMiddlewareRequestCounting(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	handler := mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))

	// Make several requests
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
	}

	if mw.GetRequestsTotal() != 5 {
		t.Errorf("expected 5 requests total, got %d", mw.GetRequestsTotal())
	}
}

func TestMetricsMiddlewareDuration(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	handler := mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequest(http.MethodGet, "/slow", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	duration := mw.GetRequestDuration()
	if duration.Count() != 1 {
		t.Errorf("expected 1 duration observation, got %d", duration.Count())
	}
	if duration.Mean() < 10 {
		t.Errorf("expected mean duration >= 10ms, got %.2f", duration.Mean())
	}
}

func TestMetricsMiddlewareActiveRequests(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	// Channel to hold the request in-flight
	hold := make(chan struct{})
	started := make(chan struct{})

	handler := mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(started)
		<-hold
		w.WriteHeader(http.StatusOK)
	}))

	// Start request in background
	go func() {
		req := httptest.NewRequest(http.MethodGet, "/hold", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
	}()

	// Wait for handler to start
	<-started

	// Check active requests
	if mw.GetActiveRequests() != 1 {
		t.Errorf("expected 1 active request, got %d", mw.GetActiveRequests())
	}

	// Release the held request
	close(hold)

	// Give time for cleanup
	time.Sleep(50 * time.Millisecond)

	if mw.GetActiveRequests() != 0 {
		t.Errorf("expected 0 active requests after completion, got %d", mw.GetActiveRequests())
	}
}

func TestMetricsMiddlewareErrorTracking(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	tests := []struct {
		status  int
		isError bool
	}{
		{http.StatusOK, false},
		{http.StatusCreated, false},
		{http.StatusBadRequest, true},
		{http.StatusNotFound, true},
		{http.StatusInternalServerError, true},
	}

	for _, tc := range tests {
		handler := mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
		}))
		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
	}

	// 3 errors: 400, 404, 500
	if mw.GetErrorCount() != 3 {
		t.Errorf("expected 3 errors, got %d", mw.GetErrorCount())
	}
}

func TestMetricsMiddlewareRequestSize(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	handler := mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))

	body := strings.NewReader(`{"key": "value", "data": "some test data here"}`)
	req := httptest.NewRequest(http.MethodPost, "/test", body)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	// Request size should be tracked (ContentLength is set by NewRequest)
	if mw.requestSize.Count() != 1 {
		t.Errorf("expected 1 request size observation, got %d", mw.requestSize.Count())
	}
}

func TestMetricsMiddlewareResponseSize(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	responseBody := "Hello, World! This is a test response."
	handler := mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(responseBody))
	}))

	req := httptest.NewRequest(http.MethodGet, "/test", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if mw.responseSize.Count() != 1 {
		t.Errorf("expected 1 response size observation, got %d", mw.responseSize.Count())
	}
}

func TestMetricsMiddlewareConcurrent(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	handler := mw.Wrap(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(5 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	}))

	var wg sync.WaitGroup
	numRequests := 50

	for i := 0; i < numRequests; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req := httptest.NewRequest(http.MethodGet, "/concurrent", nil)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
		}()
	}

	wg.Wait()

	if mw.GetRequestsTotal() != int64(numRequests) {
		t.Errorf("expected %d requests total, got %d", numRequests, mw.GetRequestsTotal())
	}
	if mw.GetActiveRequests() != 0 {
		t.Errorf("expected 0 active requests after all complete, got %d", mw.GetActiveRequests())
	}
}

func TestMetricsMiddlewareWrapFunc(t *testing.T) {
	registry := NewRegistry("test")
	mw := NewMetricsMiddleware(registry)

	handler := mw.WrapFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("wrapped func"))
	})

	req := httptest.NewRequest(http.MethodGet, "/func", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)

	if mw.GetRequestsTotal() != 1 {
		t.Errorf("expected 1 request total, got %d", mw.GetRequestsTotal())
	}
}

// ============================================================================
// metricsResponseWriter Tests
// ============================================================================

func TestMetricsResponseWriter(t *testing.T) {
	rec := httptest.NewRecorder()
	w := &metricsResponseWriter{
		ResponseWriter: rec,
		statusCode:     http.StatusOK,
	}

	// Test WriteHeader
	w.WriteHeader(http.StatusNotFound)
	if w.StatusCode() != http.StatusNotFound {
		t.Errorf("expected status 404, got %d", w.StatusCode())
	}

	// Test Write
	n, err := w.Write([]byte("test data"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if n != 9 {
		t.Errorf("expected 9 bytes written, got %d", n)
	}
	if w.BytesWritten() != 9 {
		t.Errorf("expected 9 bytes tracked, got %d", w.BytesWritten())
	}

	// Write more
	n, err = w.Write([]byte("more"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if w.BytesWritten() != 13 {
		t.Errorf("expected 13 total bytes, got %d", w.BytesWritten())
	}
}

// ============================================================================
// RouteMetrics Tests
// ============================================================================

func TestRouteMetrics(t *testing.T) {
	registry := NewRegistry("test")
	rm := NewRouteMetrics(registry)

	if rm == nil {
		t.Fatal("expected RouteMetrics, got nil")
	}

	// Track some routes
	rm.TrackRoute("/api/events", 200, 10*time.Millisecond)
	rm.TrackRoute("/api/events", 200, 20*time.Millisecond)
	rm.TrackRoute("/api/streams", 201, 5*time.Millisecond)

	// Check that route counters were created
	if len(rm.routeCounters) != 2 {
		t.Errorf("expected 2 route counters, got %d", len(rm.routeCounters))
	}
	if len(rm.routeLatency) != 2 {
		t.Errorf("expected 2 route latency histograms, got %d", len(rm.routeLatency))
	}
}

func TestSanitizeRouteName(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"/api/events", "api_events"},
		{"/api/v1/streams", "api_v1_streams"},
		{"/health", "health"},
		{"simple", "simple"},
		{"/a-b/c.d", "ab_cd"},
		{"", ""},
	}

	for _, tc := range tests {
		result := sanitizeRouteName(tc.input)
		if result != tc.expected {
			t.Errorf("sanitizeRouteName(%q) = %q, expected %q", tc.input, result, tc.expected)
		}
	}
}

func TestStatusCodeClass(t *testing.T) {
	tests := []struct {
		code     int
		expected string
	}{
		{200, "2xx"},
		{201, "2xx"},
		{301, "3xx"},
		{400, "4xx"},
		{404, "4xx"},
		{500, "5xx"},
	}

	for _, tc := range tests {
		result := statusCodeClass(tc.code)
		if result != tc.expected {
			t.Errorf("statusCodeClass(%d) = %q, expected %q", tc.code, result, tc.expected)
		}
	}
}
