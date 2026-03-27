// internal/metrics/middleware.go
package metrics

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"
)

// ============================================================================
// Metrics Middleware
// ============================================================================

// MetricsMiddleware tracks HTTP request metrics
type MetricsMiddleware struct {
	registry        *Registry
	requestsTotal   *Counter
	requestDuration *Histogram
	requestSize     *Histogram
	responseSize    *Histogram
	activeRequests  int64
	activeGauge     *Gauge
	errorCount      *Counter
}

// NewMetricsMiddleware creates a new HTTP metrics middleware
func NewMetricsMiddleware(registry *Registry) *MetricsMiddleware {
	m := &MetricsMiddleware{
		registry: registry,
	}

	m.requestsTotal = registry.RegisterCounter(
		"http_requests_total",
		"Total number of HTTP requests",
		nil,
	)

	m.requestDuration = registry.RegisterHistogram(
		"http_request_duration_ms",
		"HTTP request duration in milliseconds",
		nil,
		DefaultDurationBuckets,
	)

	m.requestSize = registry.RegisterHistogram(
		"http_request_size_bytes",
		"HTTP request size in bytes",
		nil,
		DefaultSizeBuckets,
	)

	m.responseSize = registry.RegisterHistogram(
		"http_response_size_bytes",
		"HTTP response size in bytes",
		nil,
		DefaultSizeBuckets,
	)

	m.activeGauge = registry.RegisterGauge(
		"http_active_requests",
		"Number of active HTTP requests",
		nil,
	)

	m.errorCount = registry.RegisterCounter(
		"http_errors_total",
		"Total number of HTTP errors (4xx and 5xx)",
		nil,
	)

	return m
}

// Wrap wraps an http.Handler with metrics collection
func (m *MetricsMiddleware) Wrap(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		// Track active requests
		active := atomic.AddInt64(&m.activeRequests, 1)
		m.activeGauge.Set(float64(active))
		defer func() {
			active := atomic.AddInt64(&m.activeRequests, -1)
			m.activeGauge.Set(float64(active))
		}()

		// Record request size
		if r.ContentLength > 0 {
			m.requestSize.Observe(float64(r.ContentLength))
		}

		// Wrap response writer to capture status and size
		wrapped := &metricsResponseWriter{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
		}

		// Process request
		next.ServeHTTP(wrapped, r)

		// Record metrics after request completion
		duration := time.Since(start)
		m.requestsTotal.Inc()
		m.requestDuration.Observe(float64(duration.Milliseconds()))

		// Record response size
		if wrapped.bytesWritten > 0 {
			m.responseSize.Observe(float64(wrapped.bytesWritten))
		}

		// Track errors (4xx and 5xx)
		if wrapped.statusCode >= 400 {
			m.errorCount.Inc()
		}
	})
}

// WrapFunc wraps an http.HandlerFunc with metrics collection
func (m *MetricsMiddleware) WrapFunc(next http.HandlerFunc) http.Handler {
	return m.Wrap(next)
}

// GetActiveRequests returns the current number of active requests
func (m *MetricsMiddleware) GetActiveRequests() int64 {
	return atomic.LoadInt64(&m.activeRequests)
}

// GetRequestsTotal returns the total request count
func (m *MetricsMiddleware) GetRequestsTotal() int64 {
	return int64(m.requestsTotal.Value())
}

// GetErrorCount returns the total error count
func (m *MetricsMiddleware) GetErrorCount() int64 {
	return int64(m.errorCount.Value())
}

// GetRequestDuration returns the request duration histogram
func (m *MetricsMiddleware) GetRequestDuration() *Histogram {
	return m.requestDuration
}

// ============================================================================
// metricsResponseWriter
// ============================================================================

// metricsResponseWriter wraps http.ResponseWriter to capture status and bytes
type metricsResponseWriter struct {
	http.ResponseWriter
	statusCode   int
	bytesWritten int64
}

func (w *metricsResponseWriter) WriteHeader(code int) {
	w.statusCode = code
	w.ResponseWriter.WriteHeader(code)
}

func (w *metricsResponseWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	w.bytesWritten += int64(n)
	return n, err
}

// Header returns the header map (delegates to underlying writer)
func (w *metricsResponseWriter) Header() http.Header {
	return w.ResponseWriter.Header()
}

// StatusCode returns the response status code
func (w *metricsResponseWriter) StatusCode() int {
	return w.statusCode
}

// BytesWritten returns the number of bytes written
func (w *metricsResponseWriter) BytesWritten() int64 {
	return w.bytesWritten
}

// Flush implements http.Flusher if the underlying writer supports it
func (w *metricsResponseWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

// Hijack implements http.Hijacker to support WebSocket upgrades
func (w *metricsResponseWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	if hj, ok := w.ResponseWriter.(http.Hijacker); ok {
		return hj.Hijack()
	}
	return nil, nil, fmt.Errorf("upstream ResponseWriter does not implement http.Hijacker")
}

// ============================================================================
// Path-based metrics (for route-level tracking)
// ============================================================================

// RouteMetrics tracks metrics per route pattern
type RouteMetrics struct {
	registry      *Registry
	routeCounters map[string]*Counter
	routeLatency  map[string]*Histogram
}

// NewRouteMetrics creates route-level metrics tracking
func NewRouteMetrics(registry *Registry) *RouteMetrics {
	return &RouteMetrics{
		registry:      registry,
		routeCounters: make(map[string]*Counter),
		routeLatency:  make(map[string]*Histogram),
	}
}

// TrackRoute records a request to a specific route
func (rm *RouteMetrics) TrackRoute(route string, statusCode int, duration time.Duration) {
	// Get or create counter for this route
	counterName := "http_route_requests_" + sanitizeRouteName(route)
	counter, exists := rm.routeCounters[counterName]
	if !exists {
		counter = rm.registry.RegisterCounter(
			counterName,
			"Requests for route: "+route,
			map[string]string{"route": route},
		)
		rm.routeCounters[counterName] = counter
	}
	counter.Inc()

	// Get or create latency histogram for this route
	latencyName := "http_route_latency_" + sanitizeRouteName(route)
	latency, exists := rm.routeLatency[latencyName]
	if !exists {
		latency = rm.registry.RegisterHistogram(
			latencyName,
			"Latency for route: "+route,
			map[string]string{"route": route},
			DefaultDurationBuckets,
		)
		rm.routeLatency[latencyName] = latency
	}
	latency.Observe(float64(duration.Milliseconds()))
}

// sanitizeRouteName converts a route path to a safe metric name
func sanitizeRouteName(route string) string {
	result := make([]byte, 0, len(route))
	for i := 0; i < len(route); i++ {
		c := route[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' {
			result = append(result, c)
		} else if c == '/' && len(result) > 0 {
			result = append(result, '_')
		}
	}
	return string(result)
}

// ============================================================================
// Helper: status code classification
// ============================================================================

func statusCodeClass(code int) string {
	return strconv.Itoa(code/100) + "xx"
}
